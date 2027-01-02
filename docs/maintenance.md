# Maintain an Item table

Daily appends can leave a month of small files. Even when each file is sorted, their key ranges can overlap. `icestac compact` rewrites one whole partition per Iceberg `Replace` snapshot. It preserves rows and their Iceberg lineage. It won't deduplicate IDs, compute sort keys, expire snapshots or delete replaced files.

The examples below assume you installed the CLI and set `config` to your settings file, as in the [README quickstart](../README.md#quickstart-choose-an-iceberg-catalog). They use the quickstart's `HLSS30_2.0` Collection. The [daily HLS replay](../examples/hls-daily/README.md) runs this command every seven days and keeps every report.

## Before applying

Stop new writes, let admitted writes finish and reconcile any unknown write outcomes. Exclude writers, other maintenance, relinking and table changes until the command exits. Readers can keep using retained snapshots. The CLI checks for stale metadata but takes no lock.

## Catalog requirements

You can apply plans with any compatible catalog. It must atomically reject a commit if the table UUID or main snapshot has changed, preserve custom `Replace` snapshot summaries and return authoritative metadata and snapshot history on reload. Otherwise a delayed request could overwrite newer work, or the CLI might not be able to tell whether a commit succeeded. The CLI can't verify these guarantees in advance. Use `--dry-run` if you're unsure.

We tested compaction and recovery with SQLite on local files, SQLite with MinIO, and Lakekeeper (Iceberg REST) with MinIO. We haven't tested other REST servers. See the [recovery tests and setup](iceberg-rust-integration.md#compaction-recovery-tests).

## Plan a rewrite

```sh
icestac --config "$config" compact HLSS30_2.0 --dry-run --max-input-bytes 1073741824
```

After the quickstart's January load and replay, the table had one live file, so the report showed `reason: "skip"` and `plan_id: null`. No compaction was necessary.

Dry run reads the Collection link and Item manifests, not Item data files. The JSON report includes the partition tuple, live file count, rows, compressed bytes, small-file count, order check and effective targets.

- For all layouts, two or more files smaller than half `write.target-file-size-bytes` trigger a rewrite. The budget covers **every file in the partition**, including large files. Unpartitioned tables count as one partition.
- For sorted tables, strict overlap also qualifies. Touching endpoints alone don't. Composite keys, nulls and incomplete or potentially truncated bounds can require an exact scan (`needs_order_check`). If the files are already ordered and the size trigger didn't fire, the CLI skips the rewrite. Repairing overlap can produce as many files or more. Otherwise the output must have fewer files to commit.
- Use a writable v3 table with Parquet data and one active layout. The companion supports identity and valid year/month/day/hour partitions, and multi-column identity sorts with the declared directions and null placement. Keys must be top-level boolean, int, long, string, date, timestamp or timestamptz fields. Live deletes, encryption, name mappings and mixed active schemas or layouts are unsupported.

## Apply a plan

For a table with candidates, choose exactly one of these commands:

```sh
# Copy a non-null inventory.partitions[].plan_id from the dry-run report:
icestac --config "$config" compact HLSS30_2.0 --apply PLAN_ID --max-input-bytes 1073741824
# Or let the CLI plan and visit all initial candidates, one at a time:
icestac --config "$config" compact HLSS30_2.0 --apply-all --max-input-bytes 1073741824
```

A plan ID binds the selection to the catalog record snapshot, Item table base, descriptors and limits. Use the same limits on apply. After a commit, even a plan for another month is stale.

Apply prints JSON `results` in visit order. `--apply-all` freezes the initial candidate keys and replans each against the last acknowledged base. Earlier commits stand if a later partition fails. Check `unvisited` keys and `cleanup_failures` before resuming.

## Limits

Set a positive `--max-input-bytes` for each selection. Defaults: `--max-files 10000`, `--sort-memory-bytes 134217728` (128 MiB tracked by DataFusion), `--spill-bytes 1073741824` (1 GiB of sort spill). Sorted rewrites check available scratch space under `scratch_root` or OS temp. File and row-group targets come from the table. These limits don't bound manifest I/O, process memory, total disk use or runtime. See [Resource limits](resource-limits.md#manifest-reads-per-write) for what else a rewrite costs.

## Exit codes

| Exit | What happened |
| --- | --- |
| 0 | Plan, commit or no-op (`skip`, `already_ordered`, `no_reduction`, or no candidates). |
| 1 | Invalid or stale selection, rejection before forwarding, `not_committed` after another update won, cleanup failure or reporting error. A reporting failure doesn't undo a commit. |
| 2 | `unresolved`: the catalog may have committed. Argument parsing errors also exit 2, with usage on stderr instead of a result. |
| 3 | At least one partition was deferred and no harder failure occurred. Batch mode continues past deferrals. Dry run can also exit 3. Review the limits and plan again. |

## Recovery

The CLI uses the plan ID as the work ID, but a later CLI `--apply` first replans and rejects a stale or unknown selection before calling the companion. Repeating the same CLI command after a commit is not a companion redelivery; run a fresh dry run instead.

Direct companion callers can redeliver a stable work ID. The companion assigns each invocation a fresh attempt UUID and can report `committed` for work an earlier attempt completed. In that case the report's attempt UUID identifies the current invocation, not the attempt that wrote the snapshot.

If the catalog acknowledgement is lost and time remains, the companion reloads once and walks main's history. A matching `Replace` must have the expected parent and markers, including this attempt UUID. A matching work ID alone doesn't prove this attempt committed. If another commit advanced main and the walk reaches the base without finding this attempt, the result is `not_committed`. An unchanged base alone doesn't rule out a delayed commit.

Library callers can set a deadline and reserve time for publication and reporting with `Control`. If time runs out before the companion can resolve a forwarded commit, it reports `unresolved`. The CLI uses `Control::default()` with no deadline.

If the command stops without a report or returns `unresolved`, keep possible outputs, inspect history and run a fresh dry run under exclusion. Missing history can't prove an earlier request failed. Replanning compaction is safe when the catalog rejects stale commits and the rewrite preserves rows. Don't apply this retry rule to `load --append`.

## How the CLI runs compaction

[The CLI](../crates/icestac-cli/src/compact.rs) resolves the Collection's Item table through `icestac`, then calls `iceberg-maintenance` directly. It doesn't open an `ItemWriter`. Neither library depends on the other.

1. [`plan`](../crates/iceberg-maintenance/src/lib.rs) inventories the live files and returns a decision per partition. A dry run stops here.
2. [`compact_partition`](../crates/iceberg-maintenance/src/apply.rs) reloads the table, checks its identity and looks for previously committed work before rejecting a stale base. For new work it checks the selection and limits again.
3. [`Stage::rewrite`](../crates/iceberg-maintenance/src/stage.rs) reads the partition and stages replacement files. Before publication the companion checks the output row total and verifies each file's footer. Those checks don't prove all values are equal. The [daily replay](../examples/hls-daily/README.md#what-the-checks-prove) compares rows separately.
4. [`publish::replace`](../crates/iceberg-maintenance/src/publish.rs) uses Iceberg's `rewrite_files` transaction. Readers see the replacement files through the new snapshot only after commit. See [why this differs from upsert](iceberg-rust-integration.md#why-two-file-transactions).
