//! Offline, whole-partition maintenance for native Iceberg v3 tables.
mod apply;
mod publish;
mod stage;
use anyhow::{Context, Result, ensure};
pub use apply::{Attempt, Outcome, Report, compact_partition};
use iceberg::arrow::PartitionValueCalculator;
use iceberg::spec::*;
use iceberg::table::Table;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;

/// Runtime controls are not part of the stable selection identity.
#[derive(Clone, Debug, Default)]
pub struct Control {
    pub cancel: CancellationToken,
    pub deadline: Option<Instant>,
    pub reserve: Duration,
}
impl Control {
    // Only race cancellable reads and sort polls. Never drop an in-flight file write
    // and start deleting the same path, or treat a forwarded update as cancelled.
    async fn interruptible<T>(&self, work: impl Future<Output = T>) -> Result<T> {
        self.check()?;
        let cutoff = async {
            if let Some(end) = self.deadline {
                tokio::time::sleep(
                    end.saturating_duration_since(Instant::now())
                        .saturating_sub(self.reserve),
                )
                .await;
            } else {
                std::future::pending().await
            }
        };
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => anyhow::bail!("cancelled"),
            _ = cutoff => Err(Deadline.into()),
            result = work => Ok(result),
        }
    }

    fn check(&self) -> Result<()> {
        ensure!(!self.cancel.is_cancelled(), "cancelled");
        if let Some(end) = self.deadline {
            ensure!(
                !self.reserve.is_zero(),
                "deadline requires a positive reserve"
            );
            if end.saturating_duration_since(Instant::now()) <= self.reserve {
                return Err(Deadline.into());
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
struct Deadline;
impl std::fmt::Display for Deadline {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("deadline reserve")
    }
}
impl std::error::Error for Deadline {}

/// Limits apply to one entire partition, never a subset of its files.
#[derive(Clone, Debug, Serialize)]
pub struct Limits {
    pub max_input_bytes: u64,
    pub max_files: usize,
    pub sort_memory_bytes: usize,
    pub spill_bytes: u64,
}

/// Stable binding supplied by the host, for example a Collection and catalog snapshot.
#[derive(Clone, Debug, Serialize)]
pub struct Policy {
    pub binding: String,
    pub limits: Limits,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct Key {
    pub spec_id: i32,
    pub values: Vec<(String, String, Option<String>)>,
}
#[derive(Clone, Debug, Serialize)]
pub struct Decision {
    pub key: Key,
    pub files: usize,
    pub rows: u64,
    pub bytes: u64,
    pub small_files: usize,
    pub order: &'static str,
    pub reason: &'static str,
    pub plan_id: Option<String>,
}
#[derive(Debug, Serialize)]
pub struct Inventory {
    pub snapshot_id: Option<String>,
    pub target_bytes: usize,
    pub row_group_bytes: usize,
    pub partitions: Vec<Decision>,
}

/// Inspect all live manifests, even when reporting only a single partition.
pub async fn plan(
    table: &Table,
    one: Option<&Key>,
    policy: &Policy,
    control: &Control,
) -> Result<Inventory> {
    Ok(control
        .interruptible(inventory(table, one, policy, control))
        .await??
        .0)
}

fn order_check(files: &[DataFile], order: &SortOrder) -> Result<&'static str> {
    if files.len() < 2 || order.is_unsorted() {
        return Ok("not_needed");
    }
    let [key] = order.fields.as_slice() else {
        return Ok("needs_order_check");
    };
    let id = key.source_id;
    let mut ranges = Vec::new();
    for file in files {
        let (Some(lo), Some(hi), Some(0)) = (
            file.lower_bounds().get(&id),
            file.upper_bounds().get(&id),
            file.null_value_counts().get(&id),
        ) else {
            return Ok("needs_order_check");
        };
        if matches!(lo.data_type(), PrimitiveType::String) {
            return Ok("needs_order_check");
        }
        ensure!(
            lo <= hi
                && ranges
                    .first()
                    .is_none_or(|(x, _): &(&Datum, &Datum)| x.data_type() == lo.data_type()),
            "invalid sort bounds"
        );
        ranges.push((lo, hi));
    }
    // Reversing all intervals does not change strict overlap. Sort ties by end.
    ranges.sort_by(|a, b| a.partial_cmp(b).expect("validated comparable bounds"));
    let mut end = ranges[0].1;
    for (lo, hi) in &ranges[1..] {
        if *lo < end {
            return Ok("overlap");
        }
        end = hi;
    }
    Ok("disjoint")
}

async fn inventory(
    table: &Table,
    one: Option<&Key>,
    policy: &Policy,
    control: &Control,
) -> Result<(Inventory, BTreeMap<Key, Vec<DataFile>>)> {
    control.check()?;
    let limits = &policy.limits;
    ensure!(
        limits.max_input_bytes > 0
            && limits.max_files > 0
            && limits.sort_memory_bytes > 0
            && limits.spill_bytes > 0,
        "limits must be positive"
    );
    let m = table.metadata();
    let location = table
        .metadata_location()
        .filter(|s| !s.is_empty())
        .context("missing metadata location")?;
    ensure!(
        !table.readonly() && m.format_version() == FormatVersion::V3,
        "expected writable v3 table"
    );
    let schema = table.current_schema_ref();
    let spec = m.default_partition_spec();
    let order = m
        .sort_order_by_id(m.default_sort_order_id())
        .context("unknown sort order")?;
    let valid = |id| {
        schema.as_struct().fields().iter().any(|f| {
            f.id == id
                && matches!(
                    f.field_type.as_ref(),
                    Type::Primitive(
                        PrimitiveType::Boolean
                            | PrimitiveType::Int
                            | PrimitiveType::Long
                            | PrimitiveType::String
                            | PrimitiveType::Date
                            | PrimitiveType::Timestamp
                            | PrimitiveType::Timestamptz
                    )
                )
        })
    };
    ensure!(
        (0..=i64::from(i32::MAX)).contains(&order.order_id)
            && (order.order_id == 0) == order.fields.is_empty()
            && order
                .fields
                .iter()
                .all(|f| valid(f.source_id) && f.transform == Transform::Identity),
        "unsupported sort order"
    );
    if !spec.is_unpartitioned() {
        ensure!(
            spec.fields().iter().all(|f| valid(f.source_id)
                && matches!(
                    f.transform,
                    Transform::Identity
                        | Transform::Year
                        | Transform::Month
                        | Transform::Day
                        | Transform::Hour
                )),
            "unsupported partition layout"
        );
        PartitionValueCalculator::try_new(spec, &schema)?;
    }
    let types = spec.partition_type(&schema)?;
    let props = m.table_properties();
    ensure!(
        props.encryption_key_id()?.is_none() && m.encryption_keys_iter().len() == 0,
        "encrypted table"
    );
    ensure!(
        !props.metadata_delete_after_commit_enabled()?,
        "automatic metadata deletion unsupported"
    );
    let mut report = Inventory {
        snapshot_id: m.current_snapshot_id().map(|id| id.to_string()),
        target_bytes: props.write_target_file_size_bytes()?,
        row_group_bytes: props.parquet_row_group_size_bytes()?,
        partitions: vec![],
    };
    ensure!(
        report.target_bytes > 0 && report.row_group_bytes > 0,
        "invalid writer targets"
    );
    ensure!(
        props.default_name_mapping()?.is_none(),
        "name mapping unsupported"
    );
    let mut groups: BTreeMap<Key, Vec<DataFile>> = BTreeMap::new();
    let Some(id) = m.current_snapshot_id() else {
        return Ok((report, groups));
    };
    let snapshot = m.snapshot_by_id(id).context("missing current snapshot")?;
    let manifests = table.manifest_list_reader(snapshot).load().await?;
    let reader = table.manifest_reader();
    let mut paths = HashSet::new();
    let mut sequences = BTreeMap::new();
    for entry in manifests.entries() {
        control.check()?;
        ensure!(
            entry.manifest_length > 0 && entry.key_metadata.is_none(),
            "invalid or encrypted manifest"
        );
        let manifest = reader.read(entry).await?;
        let meta = manifest.metadata();
        ensure!(
            entry.content == *meta.content()
                && meta.partition_spec().spec_id() == entry.partition_spec_id
                && m.partition_spec_by_id(entry.partition_spec_id)
                    .is_some_and(|p| p.as_ref() == meta.partition_spec()),
            "invalid manifest layout"
        );
        let mut totals = [(0u32, 0u64); 3];
        for e in manifest.entries() {
            control.check()?;
            let file = e.data_file();
            let idx = match e.status() {
                ManifestStatus::Added => 0,
                ManifestStatus::Existing => 1,
                ManifestStatus::Deleted => 2,
            };
            let (n, r) = &mut totals[idx];
            *n = n.checked_add(1).context("file count overflow")?;
            *r = r
                .checked_add(file.record_count())
                .context("row count overflow")?;
            if !e.is_alive() {
                continue;
            }
            ensure!(
                entry.content == ManifestContentType::Data
                    && file.content_type() == DataContentType::Data,
                "live deletes unsupported"
            );
            ensure!(
                meta.schema().as_struct() == schema.as_struct()
                    && spec.as_ref() == meta.partition_spec()
                    && i64::from(file.sort_order_id().unwrap_or_default()) == order.order_id,
                "mixed layouts or schema evolution"
            );
            ensure!(
                file.file_format() == DataFileFormat::Parquet
                    && file.key_metadata().is_none()
                    && !file.file_path().is_empty()
                    && paths.insert(file.file_path().to_owned()),
                "invalid, duplicate or encrypted file"
            );
            ensure!(
                (1..=i64::MAX as u64).contains(&file.record_count())
                    && (1..=i64::MAX as u64).contains(&file.file_size_in_bytes())
                    && file.equality_ids().is_none()
                    && file.referenced_data_file().is_none()
                    && file.content_offset().is_none()
                    && file.content_size_in_bytes().is_none()
                    && (!spec.is_unpartitioned() || file.partition().iter().all(|v| v.is_none()))
                    && file.partition().fields().len() == types.fields().len(),
                "invalid file counts or partition"
            );
            let mut key = Key {
                spec_id: entry.partition_spec_id,
                values: vec![],
            };
            for (value, field) in file.partition().iter().zip(types.fields()) {
                let v = value
                    .cloned()
                    .map(|v| v.try_into_json(&field.field_type))
                    .transpose()?
                    .map(|v| v.to_string());
                key.values
                    .push((field.name.clone(), field.field_type.to_string(), v));
            }
            if one.is_none_or(|k| k == &key) {
                sequences.insert(
                    file.file_path().to_owned(),
                    (e.snapshot_id(), e.sequence_number(), e.file_sequence_number),
                );
                groups.entry(key).or_default().push(file.clone());
            }
        }
        for ((files, rows), (n, r)) in [
            (entry.added_files_count, entry.added_rows_count),
            (entry.existing_files_count, entry.existing_rows_count),
            (entry.deleted_files_count, entry.deleted_rows_count),
        ]
        .into_iter()
        .zip(totals)
        {
            ensure!(
                files.is_none_or(|v| v == n) && rows.is_none_or(|v| v == r),
                "contradictory manifest summary"
            );
        }
    }
    let writer_settings = m
        .properties()
        .iter()
        .filter(|(k, _)| {
            k.starts_with("write.parquet.") || k.starts_with("write.metadata.metrics.")
        })
        .collect::<BTreeMap<_, _>>();
    for (key, files) in &mut groups {
        control.check()?;
        files.sort_by(|a, b| a.file_path().cmp(b.file_path()));
        let mut digest = Sha256::new();
        let mut add = |bytes: Vec<u8>| {
            digest.update((bytes.len() as u64).to_be_bytes());
            digest.update(bytes)
        };
        add(serde_json::to_vec(&(
            "iceberg-maintenance-v1",
            &writer_settings,
            policy,
            table.identifier(),
            m.uuid().to_string(),
            location,
            id,
            m.current_schema_id(),
            order.order_id,
            key,
            report.target_bytes,
            report.row_group_bytes,
            spec.as_ref(),
            order.as_ref(),
            schema.as_struct().fields(),
        ))?);
        let mut small = 0;
        let mut rows = 0u64;
        let mut bytes = 0u64;
        for f in files.iter() {
            control.check()?;
            rows = rows
                .checked_add(f.record_count())
                .context("row count overflow")?;
            bytes = bytes
                .checked_add(f.file_size_in_bytes())
                .context("size overflow")?;
            small +=
                usize::from(u128::from(f.file_size_in_bytes()) * 2 < report.target_bytes as u128);
            add(serde_json::to_vec(&(
                f.file_path(),
                f.record_count(),
                f.file_size_in_bytes(),
                f.first_row_id(),
                f.sort_order_id(),
                f.split_offsets(),
                sequences[f.file_path()],
            ))?);
            for map in [
                f.column_sizes(),
                f.value_counts(),
                f.null_value_counts(),
                f.nan_value_counts(),
            ] {
                add(serde_json::to_vec(&map.iter().collect::<BTreeMap<_, _>>())?)
            }
            for bounds in [f.lower_bounds(), f.upper_bounds()] {
                let ordered = bounds
                    .iter()
                    .map(|(k, v)| Ok((*k, v.to_bytes()?)))
                    .collect::<Result<BTreeMap<_, _>>>()?;
                add(serde_json::to_vec(&ordered)?);
            }
        }
        let order = order_check(files, order)?;
        let selected = small >= 2 || matches!(order, "overlap" | "needs_order_check");
        let reason = if !selected {
            "skip"
        } else if bytes > limits.max_input_bytes || files.len() > limits.max_files {
            "deferred"
        } else {
            "planned"
        };
        report.partitions.push(Decision {
            key: key.clone(),
            files: files.len(),
            rows,
            bytes,
            small_files: small,
            order,
            reason,
            plan_id: (reason == "planned").then(|| hex::encode(digest.finalize())),
        });
    }
    control.check()?;
    Ok((report, groups))
}
