# Append HLS Items daily and compact each week

In the [quickstart](../../README.md#load-and-replay-january) we loaded January in one file. What if we get a file a day instead? By January 7 we have seven files. Each one is sorted by Hilbert key, but a search near the same place could still need data from all seven.

We'll replay January and February 2026, compact the archive once a week and use DuckDB to check that the Items didn't change. You can [follow the reports](#follow-the-first-week) without running the demo.

## Run from the repository root

Use Rust 1.95+, Bash, `realpath`, `mktemp`, `jq` for inspecting reports and the DuckDB CLI (tested with 2.0.1). Allow several GiB for the release build, scratch, daily inputs and retained snapshots. Install the DuckDB extensions once:

```sh
duckdb -c 'INSTALL httpfs; INSTALL spatial; INSTALL sqlite; INSTALL iceberg;'
```

If you've run the [monthly example](../hls/README.md), set `inputs` to the `target/hls.…` directory it printed. You'll need both prepared files, `jan.parquet` and `feb.parquet`. The quickstart only prepares January.

Otherwise, prepare the two months without loading them into Iceberg:

```sh
mkdir -p target
inputs=$(mktemp -d "$PWD/target/hls-input.XXXXXXXX")
(cd "$inputs" && duckdb -bail) < examples/hls/prepare.sql
```

[prepare.sql](../hls/prepare.sql) reads NASA's STAC metadata over HTTPS, not imagery. To use a local copy, export `HLS_ARCHIVE` as the absolute path to `year=2026` before preparation. Keep the `month=1/HLSS30_2.0-2026-1.parquet` and `month=2/HLSS30_2.0-2026-2.parquet` layout.

Choose one backend. For **SQLite and local files**, run:

```sh
bash examples/hls-daily/run.sh "$inputs"
```

### Replay against Lakekeeper and MinIO

For **Lakekeeper and MinIO**, follow the [local Lakekeeper setup](../../dev/lakekeeper/README.md) first. With `curl` and `jq` installed, run:

```sh
bash examples/hls-daily/run.sh "$inputs" lakekeeper
```

The script creates a fresh `daily_…` namespace in the `dev` warehouse, looks up snapshot metadata through REST and reads files from MinIO. It leaves both tables and their files in place. Use only the local development stack: [minio.sql](minio.sql) uses its fixed test credentials.

## From two months to 59 appends

[run.sh](run.sh) builds the release CLI and prints a new `target/hls-daily.…` directory. Keep it in place. The configuration uses absolute paths for scratch and, with SQLite, the catalog and warehouse. Neither route reuses the monthly example's tables.

1. During preparation, DuckDB filters out invalid footprints with `ST_IsValid` and computes `hilbert_key` from each geometry using the same world bounds for both months. Nearby scenes tend to have similar keys. icestac sorts by the supplied key; it doesn't compute it.
2. [split.sql](split.sql) checks that IDs are unique across both months, that timestamps and keys aren't null and that all 59 UTC dates are present. DuckDB writes one Parquet input per UTC day. This check matters because `load --append` skips the live ID lookup. Replaying a day into the same table can duplicate Items.
3. The CLI links `HLSS30_2.0` to `hlss3020`, partitioned by `month:datetime` and sorted by `hilbert_key`, with a 42 MiB row-group target. Each append sorts just that day's rows. Tomorrow's scenes can fall anywhere in today's key range.

The script waits for each CLI process to exit before starting the next. Keep other writers and maintenance jobs off these tables. The CLI doesn't take a lock.

## Follow the first week

These numbers come from one Lakekeeper/MinIO replay. Use the directory printed by your run as the working directory for the rest of the commands. The saved reports work with either backend. Expect different snapshot IDs and possibly different file sizes.

```sh
jq '{inserted, replaced}' 2026-01-01.load.json
jq -s 'map(.inserted) | add' 2026-01-0[1-7].load.json
```

January 1 inserted 5,077 Items and replaced none. By January 7 the seven appends had inserted 37,800 Items. Now compare the two dry runs with the `--apply-all` result between them:

```sh
jq '.inventory | {snapshot_id, partitions}' 2026-01-07.before.json
jq '.results[] | {status, snapshot_id, input_files, output_files, rows}' 2026-01-07.apply.json
jq '.inventory | {snapshot_id, partitions}' 2026-01-07.after.json
```

| January 7 report | Live files | Rows | What to look for |
| --- | ---: | ---: | --- |
| Before | 7 | 37,800 | January (`datetime_month` 672) has seven small files and `order: "overlap"`. The planner returns `reason: "planned"` and a plan ID. |
| Apply | 7 → 1 | 37,800 | `status: "committed"`. Iceberg records a `Replace` snapshot, `7846116910588243218` in our run. |
| After | 1 | 37,800 | The inventory points to that snapshot. With one file left, `reason` is `skip` and `plan_id` is null. |

The rewrite sorted the whole month to date. Compressed data went from 10,663,180 to 10,586,638 bytes, including in a fresh SQLite replay. Fewer files don't guarantee fewer bytes: in an earlier SQLite run, the first rewrite grew from 10,627,119 to 10,646,577 bytes. These totals count live files. `Replace` doesn't reclaim the files that older snapshots still reference.

## Why nine rounds produced ten commits

After January 28, one file held the first four weeks. The next seven appends added three January files and four February files. Look at the month keys and plan IDs on February 4:

```sh
jq '.inventory.partitions[] | {key, files, rows, order, plan_id}' 2026-02-04.before.json
jq '.results[] | {key, plan_id, status, snapshot_id}' 2026-02-04.apply.json
jq '.inventory.partitions[] | {key, files, rows, reason}' 2026-02-04.after.json
```

| Month | Files before → after | Rows before and after |
| --- | ---: | ---: |
| January (672) | 4 → 1 | 146,645 |
| February (673) | 4 → 1 | 19,758 |

Both months had overlapping key ranges within the partition. `--apply-all` committed January first. That changed the table snapshot, so the CLI replanned February. Compare February's `plan_id` before and during apply: it changed even though the February files hadn't. Each month gets its own commit. If the second fails, the first stands.

The eighth full week ended February 25. The script ran a ninth round for February 26–28. January still had one file, so the planner skipped it. February's previous output and three new files became one file with 147,266 rows. That left 293,911 Items in two live files.

```sh
jq '.inventory.partitions[] | {files, rows, reason}' 2026-02-28.after.json
jq -s '{rounds: length, commits: ([.[].results[] | select(.status == "committed")] | length)}' *.apply.json
```

## What the checks prove

Both SQLite/local and Lakekeeper/MinIO completed 59 appends, nine rounds and ten committed rewrites. For each round [check.sql](check.sql) uses DuckDB to compare:

- **Before and after:** `EXCEPT ALL` in both directions checks complete Item rows, including duplicate counts. On February 4 this compares the snapshots on either side of both commits.
- **Daily inputs and current snapshot:** the same comparison checks `id`, `datetime` and `hilbert_key` through that day. It doesn't compare every source field.
- **Physical layout:** the after report must have fewer live files in total. The script also prints compressed bytes before and after.

In a separate check of the Lakekeeper run, we counted 59 appends and ten `Replace` snapshots in REST history. Across the ten committed output files we found 293,911 distinct Item IDs and as many distinct Iceberg row IDs. No row lacked a row ID or last-updated sequence number, and Hilbert keys never decreased within a file. We didn't compare lineage per Item across the HLS snapshots. The smaller [recovery fixture](../../crates/iceberg-maintenance/tests/recovery/mod.rs) checks row IDs and sequence numbers across a rewrite.

Two follow-ups use separate test data:

- **Correct a value.** The [CLI load test](../../crates/icestac-cli/tests/table/load.rs) (`import_correct_and_append`) changes an existing Item with an upsert. The quickstart replays identical rows. Neither operation belongs in this append-only input sequence.
- **Search by geometry.** The [Rust spatial search tests](../../crates/icestac/tests/search_spatial.rs) use `bbox` and `intersects`. We expect sorting across days to help spatial queries skip data, but we didn't measure that here. The CLI has no search command.

## Inspect a run

To check the current table rather than the saved reports, run this from the replay directory with the catalog available:

```sh
../release/icestac --config icestac.toml compact HLSS30_2.0 \
    --dry-run --max-input-bytes 1073741824 --sort-memory-bytes 536870912
```

The replay allows 1 GiB compressed input per partition, 512 MiB of tracked sort memory and the default 1 GiB spill budget. An earlier run with the 128 MiB sort default stopped before publication in week four. We don't know why it failed or the minimum budget. The sort setting doesn't cap process memory.

## If a run stops

Keep other writers, maintenance and table changes out while you inspect the reports and snapshot history. A missing response doesn't mean the commit failed. Keep possible outputs. For an unresolved compaction, run a fresh dry run under exclusion and follow the [recovery guide](../../docs/maintenance.md#recovery). Don't retry an uncertain append without checking whether its rows landed.

We tested compaction recovery separately on SQLite/local, SQLite/MinIO and Lakekeeper/MinIO. The daily runner only offers the first and last combinations. To repeat the demo, run the script from the repository root with the same prepared inputs. It creates a fresh SQLite warehouse or Lakekeeper namespace.
