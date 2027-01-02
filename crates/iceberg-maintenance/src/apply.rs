use super::{Control, Key, Policy, inventory, publish, stage::Stage};
use anyhow::{Context, Result, ensure};
use futures::FutureExt;
use iceberg::Catalog;
use iceberg::spec::{DataFile, PrimitiveLiteral, PrimitiveType, Type};
use iceberg::table::Table;
use parquet::basic::LogicalType;
use parquet::file::metadata::{FooterTail, ParquetMetaDataReader};
use serde::Serialize;
use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::{Arc, Mutex};
use uuid::Uuid;

pub struct Attempt<'a> {
    pub work_id: &'a str,
    pub plan_id: &'a str,
    pub key: &'a Key,
    pub scratch_root: Option<&'a Path>,
    pub control: &'a Control,
}
#[derive(Debug, Serialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum Outcome {
    Committed {
        snapshot_id: String,
        #[serde(skip)]
        metadata_location: Option<String>,
    },
    NotCommitted,
    Unresolved,
    AlreadyOrdered,
    NoReduction,
    Deferred {
        reason: &'static str,
    },
    Rejected {
        reason: String,
    },
}
#[derive(Debug, Serialize)]
pub struct Report {
    pub work_id: String,
    pub attempt_id: Uuid,
    pub plan_id: String,
    pub input_files: usize,
    pub input_bytes: u64,
    pub output_files: usize,
    pub output_bytes: u64,
    pub rows: u64,
    pub cleanup_failures: usize,
    #[serde(flatten)]
    pub outcome: Outcome,
}

/// Apply one reviewed selection under host-enforced exclusion of all other writers.
/// Work IDs must be unique per logical event and stable across its redeliveries.
pub async fn compact_partition(
    catalog: &dyn Catalog,
    base: &Table,
    policy: &Policy,
    a: Attempt<'_>,
) -> Report {
    let mut report = Report {
        work_id: a.work_id.into(),
        attempt_id: Uuid::new_v4(),
        plan_id: a.plan_id.into(),
        input_files: 0,
        input_bytes: 0,
        output_files: 0,
        output_bytes: 0,
        rows: 0,
        cleanup_failures: 0,
        outcome: Outcome::Unresolved,
    };
    let paths = Arc::new(Mutex::new(Vec::new()));
    let preparation = async {
        ensure!(!a.work_id.is_empty(), "empty work ID");
        let table = a
            .control
            .interruptible(catalog.load_table(base.identifier()))
            .await??;
        ensure!(
            table.identifier() == base.identifier()
                && table.metadata().uuid() == base.metadata().uuid(),
            "changed table identity"
        );
        if let Some(id) = publish::prior(table.metadata(), a.work_id) {
            return Ok(Err(Outcome::Committed {
                snapshot_id: id.to_string(),
                metadata_location: table.metadata_location().map(str::to_owned),
            }));
        }
        ensure!(
            table.metadata() == base.metadata()
                && table.metadata_location() == base.metadata_location(),
            "stale base"
        );
        let (inv, mut groups) = a
            .control
            .interruptible(inventory(&table, Some(a.key), policy, a.control))
            .await??;
        let decision = inv.partitions.first().context("missing partition")?;
        report.input_bytes = decision.bytes;
        report.input_files = decision.files;
        report.rows = decision.rows;
        if decision.reason == "deferred" {
            return Ok(Err(Outcome::Deferred {
                reason: "partition exceeds input limits",
            }));
        }
        ensure!(decision.plan_id.as_deref() == Some(a.plan_id), "stale plan");
        let files = groups.remove(a.key).context("missing partition files")?;
        let mut scratch = tempfile::Builder::new();
        scratch.prefix("iceberg-maintenance-");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            scratch.permissions(std::fs::Permissions::from_mode(0o700));
        }
        let scratch = match a.scratch_root {
            Some(root) => scratch.tempdir_in(root)?,
            None => scratch.tempdir()?,
        };
        let space = rustix::fs::statvfs(scratch.path())?;
        if !table.metadata().default_sort_order().is_unsorted()
            && space.f_bavail.saturating_mul(space.f_frsize) < policy.limits.spill_bytes
        {
            return Ok(Err(Outcome::Deferred {
                reason: "insufficient free scratch",
            }));
        }
        let stage = Stage {
            table: &table,
            limits: &policy.limits,
            control: a.control,
            scratch: scratch.path(),
            attempt: report.attempt_id,
            paths: paths.clone(),
        };
        let check_order = decision.small_files < 2 && decision.order == "needs_order_check";
        let (repair, output) = stage.rewrite(&files, check_order).await?;
        if check_order && !repair {
            return Ok(Err(Outcome::AlreadyOrdered));
        }
        report.output_files = output.len();
        ensure!(
            output
                .iter()
                .map(|f| u128::from(f.record_count()))
                .sum::<u128>()
                == u128::from(report.rows),
            "row count changed"
        );
        for file in &output {
            a.control.check()?;
            report.output_bytes = report
                .output_bytes
                .checked_add(file.file_size_in_bytes())
                .context("output byte overflow")?;
            a.control.interruptible(verify(&table, file)).await??;
        }
        if !repair && decision.small_files < 2 {
            return Ok(Err(Outcome::AlreadyOrdered));
        }
        if !repair && output.len() >= files.len() {
            return Ok(Err(Outcome::NoReduction));
        }
        Ok::<_, anyhow::Error>(Ok((files, output)))
    };
    let prepared = AssertUnwindSafe(preparation)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| Err(anyhow::anyhow!("staging panic")));
    let result = match prepared {
        Ok(Ok((files, output))) => {
            publish::replace(catalog, base, a.control, &report, files, output).await
        }
        Ok(Err(status)) => Ok(status),
        Err(e) => Err(e),
    };
    report.outcome = result.unwrap_or_else(|e| {
        use datafusion::common::DataFusionError;
        if e.is::<super::Deadline>() {
            return Outcome::Deferred {
                reason: "deadline reserve",
            };
        }
        if let Some(err) = e.downcast_ref::<DataFusionError>()
            && matches!(err.find_root(), DataFusionError::ResourcesExhausted(_))
        {
            return Outcome::Deferred {
                reason: "sort resources exhausted; increase memory or spill budget",
            };
        }
        Outcome::Rejected {
            reason: e.to_string(),
        }
    });
    if !matches!(
        report.outcome,
        Outcome::Unresolved | Outcome::NotCommitted | Outcome::Committed { .. }
    ) {
        let tracked = std::mem::take(&mut *paths.lock().unwrap_or_else(|e| e.into_inner()));
        for path in tracked {
            if !matches!(
                AssertUnwindSafe(base.file_io().delete(&path))
                    .catch_unwind()
                    .await,
                Ok(Ok(()))
            ) {
                report.cleanup_failures += 1
            }
        }
    }
    report
}

async fn verify(table: &Table, file: &DataFile) -> Result<()> {
    let input = table.file_io().new_input(file.file_path())?;
    let size = input.metadata().await?.size;
    ensure!(
        size == file.file_size_in_bytes() && size >= 8,
        "invalid output size"
    );
    let reader = input.reader().await?;
    let tail = reader.read(size - 8..size).await?;
    let tail = FooterTail::try_new(tail.as_ref().try_into()?)?;
    let end = size - 8;
    let start = end
        .checked_sub(tail.metadata_length() as u64)
        .context("invalid footer size")?;
    let md = ParquetMetaDataReader::decode_metadata(&reader.read(start..end).await?)?;
    ensure!(
        u64::try_from(md.file_metadata().num_rows())? == file.record_count(),
        "footer count mismatch"
    );
    let desc = md.file_metadata().schema_descr();
    for field in table.current_schema_ref().as_struct().fields() {
        let Type::Primitive(PrimitiveType::Geometry(geometry)) = field.field_type.as_ref() else {
            continue;
        };
        let i = desc
            .columns()
            .iter()
            .position(|c| {
                c.name() == field.name
                    && c.self_type().get_basic_info().has_id()
                    && c.self_type().get_basic_info().id() == field.id
            })
            .context("missing geometry field ID")?;
        let column = desc.column(i);
        let Some(LogicalType::Geometry(g)) = column.logical_type_ref() else {
            anyhow::bail!("lost geometry annotation")
        };
        ensure!(
            g.crs.as_deref().unwrap_or("OGC:CRS84") == geometry.crs(),
            "changed geometry CRS"
        );
        let mut nulls = 0u64;
        for rg in md.row_groups() {
            let c = rg.column(i);
            let n = c
                .statistics()
                .and_then(|s| s.null_count_opt())
                .context("missing geometry null count")?;
            nulls = nulls.checked_add(n).context("geometry count overflow")?;
            let bbox = c.geo_statistics().and_then(|s| s.bounding_box());
            if n == u64::try_from(rg.num_rows())? {
                ensure!(bbox.is_none(), "all-null geometry has bounds");
                continue;
            }
            let b = bbox.context("missing geometry row-group bounds")?;
            for (map, x, y, lower) in [
                (file.lower_bounds(), b.get_xmin(), b.get_ymin(), true),
                (file.upper_bounds(), b.get_xmax(), b.get_ymax(), false),
            ] {
                let Some(PrimitiveLiteral::Binary(bytes)) = map.get(&field.id).map(|d| d.literal())
                else {
                    anyhow::bail!("missing geometry file bounds")
                };
                ensure!(bytes.len() >= 16, "invalid geometry bounds");
                for (raw, value) in bytes.as_chunks::<8>().0.iter().zip([x, y]) {
                    let v = f64::from_le_bytes(*raw);
                    ensure!(
                        value.is_finite()
                            && v.is_finite()
                            && if lower { v <= value } else { v >= value },
                        "inconsistent geometry bounds"
                    );
                }
            }
        }
        if nulls == file.record_count() {
            ensure!(
                !file.lower_bounds().contains_key(&field.id)
                    && !file.upper_bounds().contains_key(&field.id),
                "all-null geometry has file bounds"
            );
        }
        ensure!(
            file.null_value_counts().get(&field.id) == Some(&nulls),
            "geometry null count mismatch"
        );
    }
    Ok(())
}
