use super::{Settings, open_catalog, write_json};
use clap::{ArgGroup, Args};
use iceberg::{NamespaceIdent, TableIdent};
use iceberg_maintenance::{Attempt, Control, Limits, Outcome, Policy, compact_partition, plan};
use serde_json::json;
use std::num::{NonZeroU64, NonZeroUsize};
use std::process::ExitCode;

#[derive(Args)]
#[command(group(ArgGroup::new("mode").required(true).args(["dry_run","apply","apply_all"])))]
pub(super) struct Compact {
    collection: String,
    /// Inspect manifests without scanning data or staging files.
    #[arg(long)]
    dry_run: bool,
    /// Revalidate one exact selection from a dry run.
    #[arg(long, value_name = "PLAN_ID")]
    apply: Option<String>,
    /// Visit initial candidate partitions sequentially, replanning between commits.
    #[arg(long)]
    apply_all: bool,
    /// Maximum compressed data bytes in a whole partition.
    #[arg(long)]
    max_input_bytes: NonZeroU64,
    #[arg(long, default_value = "10000")]
    max_files: NonZeroUsize,
    #[arg(long, default_value = "134217728")]
    sort_memory_bytes: NonZeroUsize,
    #[arg(long, default_value = "1073741824")]
    spill_bytes: NonZeroU64,
}
impl Compact {
    pub(super) async fn run(self, settings: Settings) -> Result<ExitCode, String> {
        let scratch = settings.scratch_root.clone();
        let records = TableIdent::new(
            NamespaceIdent::new(
                settings
                    .namespace
                    .clone()
                    .unwrap_or_else(|| "icestac".into()),
            ),
            settings.table.clone().unwrap_or_else(|| "catalog".into()),
        );
        let (stac, catalog) = open_catalog(settings).await?;
        let records_base = catalog
            .load_table(&records)
            .await
            .map_err(|_| "cannot load records table")?;
        let mut table = stac
            .item_table(&self.collection)
            .await
            .map_err(|_| "cannot resolve linked Item table")?;
        let schema = iceberg::arrow::schema_to_arrow_schema(&table.current_schema_ref())
            .map_err(|_| "cannot read linked table schema")?;
        icestac::item_schema(&schema).map_err(|_| "linked table lacks an Item schema")?;
        let policy = Policy {
            binding: json!([
                self.collection,
                records,
                records_base.metadata().uuid().to_string(),
                records_base
                    .metadata()
                    .current_snapshot_id()
                    .map(|id| id.to_string())
            ])
            .to_string(),
            limits: Limits {
                max_input_bytes: self.max_input_bytes.get(),
                max_files: self.max_files.get(),
                sort_memory_bytes: self.sort_memory_bytes.get(),
                spill_bytes: self.spill_bytes.get(),
            },
        };
        let control = Control::default();
        let inventory = plan(&table, None, &policy, &control)
            .await
            .map_err(|_| "cannot plan compaction; check layout, manifests and storage access")?;
        if self.dry_run {
            write_json(&json!({"limits":policy.limits,"inventory":inventory}))?;
            return Ok(
                if inventory.partitions.iter().any(|d| d.reason == "deferred") {
                    ExitCode::from(3)
                } else {
                    ExitCode::SUCCESS
                },
            );
        }
        let candidates = inventory
            .partitions
            .iter()
            .filter(|d| {
                if self.apply_all {
                    d.reason != "skip"
                } else {
                    d.plan_id.is_some() && d.plan_id == self.apply
                }
            })
            .collect::<Vec<_>>();
        if !self.apply_all && candidates.len() != 1 {
            return Err("stale or unknown plan ID; repeat --dry-run".into());
        }
        let mut results = vec![];
        let mut code = 0;
        let mut expected = inventory.snapshot_id.clone();
        let mut location = table.metadata_location().map(str::to_owned);
        for initial in candidates {
            let key = &initial.key;
            if matches!(code, 1 | 2) {
                results.push(json!({"key":key,"status":"unvisited"}));
                continue;
            }
            let step = async {
                let current = catalog
                    .load_table(&records)
                    .await
                    .map_err(|_| "cannot refresh records")?;
                if current.metadata_location() != records_base.metadata_location()
                    || current.metadata() != records_base.metadata()
                {
                    return Err("records changed");
                }
                let fresh = stac
                    .item_table(&self.collection)
                    .await
                    .map_err(|_| "cannot refresh binding")?;
                if fresh.identifier() != table.identifier()
                    || fresh.metadata().uuid() != table.metadata().uuid()
                    || fresh
                        .metadata()
                        .current_snapshot_id()
                        .map(|id| id.to_string())
                        != expected
                    || fresh.metadata_location() != location.as_deref()
                {
                    return Err("unexpected table change");
                }
                table = fresh;
                let inv = plan(&table, Some(key), &policy, &control)
                    .await
                    .map_err(|_| "cannot replan")?;
                let d = inv.partitions.first().ok_or("missing partition")?;
                let Some(id) = d.plan_id.as_deref() else {
                    if !self.apply_all {
                        return Err("stale selection");
                    }
                    let reason = if d.reason == "deferred" {
                        code = 3;
                        if d.bytes > policy.limits.max_input_bytes {
                            "partition exceeds max_input_bytes"
                        } else {
                            "partition exceeds max_files"
                        }
                    } else {
                        "partition no longer qualifies"
                    };
                    return Ok(json!({
                        "key":key, "status":d.reason, "reason":reason,
                        "input_bytes":d.bytes, "input_files":d.files, "rows":d.rows
                    }));
                };
                if self.apply.as_ref().is_some_and(|requested| requested != id) {
                    return Err("stale selection");
                }
                let report = compact_partition(
                    catalog.as_ref(),
                    &table,
                    &policy,
                    Attempt {
                        key,
                        work_id: id,
                        plan_id: id,
                        scratch_root: scratch.as_deref(),
                        control: &control,
                    },
                )
                .await;
                match &report.outcome {
                    Outcome::Committed {
                        snapshot_id,
                        metadata_location,
                    } => {
                        expected = Some(snapshot_id.clone());
                        location = metadata_location.clone();
                    }
                    Outcome::Unresolved => code = 2,
                    Outcome::NotCommitted | Outcome::Rejected { .. } => code = 1,
                    Outcome::Deferred { .. } => code = 3,
                    _ => {}
                }
                if report.cleanup_failures > 0 {
                    code = 1
                }
                let mut value = json!(report);
                // Backend errors can include connection strings and private file paths.
                if matches!(report.outcome, Outcome::Rejected { .. }) {
                    value["reason"] = json!("compaction rejected before publication");
                }
                value["key"] = json!(key);
                Ok(value)
            }
            .await;
            results.push(step.unwrap_or_else(|reason| {
                code = 1;
                json!({"key":key,"status":"rejected","reason":reason})
            }));
        }
        if let Err(message) = write_json(&json!({"limits":policy.limits,"results":results})) {
            if code != 2 {
                return Err(message.into());
            }
            // A broken pipe must not turn an uncertain publication into exit 1.
            eprintln!("icestac: unresolved compaction; {message}");
        }
        Ok(ExitCode::from(code))
    }
}
