# Resource limits

`ItemWriter::write` is not constant-memory and has no hard limits. Its resource use is measured, not guaranteed. The figures below come from the ignored scale tests in [writer_scale.rs](../crates/icestac/tests/writer_scale.rs), one run per case in a fresh process, on one shared workstation: Fedora 44, Linux 7.3.6, btrfs on LUKS, 16 CPUs, 31 GiB RAM, `rustc 1.100.1`, the default `--release` profile, and a local filesystem warehouse with the scratch root on the same volume. Expect other hosts, filesystems and object stores to differ. These tests didn't measure remote storage or exercise recovery. The [compaction recovery tests](iceberg-rust-integration.md#compaction-recovery-tests) cover a separate operation.

The release scale runs used the earlier unpartitioned `ItemWriter::post` API, Iceberg fork `d5b2d854`, Arrow/Parquet 60.2 and rusqlite 0.39. The examples below use the current `write` name. See [the fork guide](iceberg-rust-integration.md#what-we-carry-in-the-fork) for the current dependencies. Don't use the scale figures to size a sorted HLS replay.

Two row shapes were used. The "long ID" shape has a 256-byte ID repeated in nested link and asset URLs, a WKB point and a timestamp, which is about 1,070 bytes of Arrow memory per row (`get_array_memory_size`). The "short ID" shape has a 10-byte ID and a 512-character pseudorandom title, about 740 bytes of Arrow IPC per row. To reproduce a case:

```bash
SCALE_ROWS=600000 SCALE_BATCH=512 SCALE_VERIFY=0 cargo test --release --locked \
    --test writer_scale larger_than_memory -- --exact --ignored --nocapture
```

Each write prints one `key=value` line. `SCALE_VERIFY=0` skips the verification scans, which otherwise add memory. The module documentation in the test file lists the other variables.

## Summary

The figures in this summary are for unpartitioned, unsorted writes. Partitioning or sorting adds a spillable sort over the submission and any rewritten survivors. Allow extra scratch space for both.

- Scratch holds the normalized submission and an ID index, so it grows with the submitted rows, not the table: about 1.3 times the Arrow IPC size (1.06 to 1.3 measured) and far above the final Parquet size. See [Scratch](#scratch).
- Peak RSS stays near 40 to 60 MiB with 512-row batches and 1 MiB row groups. It rises to about 3.5 to 5 times the batch's Arrow size for large batches, and to about 100 MiB or more with the 128 MiB default row groups. See [Memory](#memory).
- Upsert scans every live ID even when all incoming IDs are new. Replacements rewrite whole files. See [Rewrite cost and file count](#rewrite-cost-and-file-count).
- Geometry validation costs about 35 ns per vertex, measured in isolation. Simple footprints add little, but polygons with thousands of vertices can dominate write time. See [Geometry validation](#geometry-validation).
- Every write reads every manifest of the current snapshot at least twice, and the Iceberg overwrite reviewed below didn't merge manifests, so this metadata grows with the number of past writes. This comes from reading the code, not from measurement. See [Manifest reads per write](#manifest-reads-per-write).
- `WriterLimits` are early guard rails. Set `max_batch_bytes` from your RSS budget and `max_scratch_bytes` to your scratch budget for one attempt. Neither bounds Parquet buffers, and `max_scratch_bytes` is checked only between batches and after matching. See [Choosing WriterLimits](#choosing-writerlimits).

## Prerequisites

- A private scratch root on a local volume with a quota, sized at least 1.3 times the Arrow IPC size of the largest submission (measured 1.06 to 1.3, about 1.2 times `get_array_memory_size` for the long ID shape), plus headroom for longer IDs and many replaced rows. Add the usage of any other writer that shares the volume.
- A Tokio runtime that keeps driving I/O until admitted work drains, even after a write is cancelled.
- Exclusive ownership of the physical table by one `ItemWriter` shared between callers. For the lifetime of the owner, exclude independent owners (including table aliases), external writes and external maintenance (compaction, snapshot expiry, orphan file removal). `ItemWriter` does not run compaction. Use [offline compaction](maintenance.md) between writers.
- Warehouse storage that can hold the removed files plus the staged files at the same time. Rewritten files keep occupying space until old snapshots are expired, which is maintenance and must happen while no owner is active.

## Scratch

A write spools the normalized submission as an Arrow IPC stream and indexes every ID in SQLite, so scratch grows with the number of submitted rows, not with the size of the table or of the final Parquet files. Peak scratch was 1,283 bytes per row for the long ID shape (989 bytes of IPC plus 294 bytes of SQLite, 23% of the total), the same at 300,000, 600,000 and 1,200,000 rows with 512-row batches (1,293 with 128-row batches, because each batch adds IPC message overhead). That is 1.3 times the IPC size and 1.2 times `get_array_memory_size`:

| Submitted rows | Batch rows | Peak scratch | SQLite share | Write time | Max RSS |
| --- | --- | --- | --- | --- | --- |
| 300,000 | 128 | 369.9 MiB | 84.2 MiB | 11.2 s | 40.6 MiB |
| 300,000 | 512 | 367.1 MiB | 84.2 MiB | 5.8 s | 41.0 MiB |
| 300,000 | 8,192 | 366.3 MiB | 84.2 MiB | 3.7 s | 64.9 MiB |
| 300,000 | 65,536 | 366.2 MiB | 84.2 MiB | 3.7 s | 266.4 MiB |
| 600,000 | 512 | 734.2 MiB | 168.3 MiB | 11.9 s | 49.5 MiB |
| 1,200,000 | 512 | 1,468.8 MiB | 336.6 MiB | 22.5 s | 56.8 MiB |

Each submission also replaced one row. The Parquet output was 5.7 MiB for the 300,000 row case and 22.6 MiB for the 1,200,000 row case, so scratch was about 65 times the final data because the IDs and nested URLs compress well. Size scratch from the uncompressed Arrow size of the submission, not from its Parquet size.

The SQLite share depends on ID length. The short ID shape used 741 bytes of IPC and 44 bytes of SQLite per row (6%) when inserting, 1.06 times the IPC size. SQLite also stores the data file path of every replaced row, so a submission that replaced 131,072 existing rows and inserted one grew its index to 227 bytes per row (23% of 971 bytes per row). The warehouse paths in that run were roughly 160 characters (an estimate). Plan for up to 1.3 times the IPC size, and more for longer IDs or paths.

The sampler that reports `peak_scratch_bytes` polls file lengths about every 10 ms, so these figures are approximate. SQLite pages that are still in its 4 MiB cache are not counted until they are written.

## Memory

Max RSS is the figure from `/usr/bin/time -v` with the verification scans off, so it includes seeding and the second write. A fresh test process sits at about 24 MiB before the first write starts. These runs used a 1 MiB Parquet row-group target and 16 MiB rolling target through the table properties `write.parquet.row-group-size-bytes` and `write.target-file-size-bytes`.

- Row count had a small effect: 41.0, 49.5 and 56.8 MiB at 300,000, 600,000 and 1,200,000 rows with 512-row batches.
- Batch size mattered once batches were large. Normalization makes a copy of each input batch. Peak RSS rose to 64.9 MiB with 8.8 MB batches and 266 MiB with 70 MB batches, which is roughly 3.5 to 5 times the batch's Arrow size above the baseline. A 512-row batch of these rows was 0.55 MB, and 128-row and 512-row batches had the same RSS.
- The Parquet row-group target mattered. With the table defaults (128 MiB row groups, 512 MiB rolling target), max RSS was 102.3, 102.5 and 118.3 MiB for the same three row counts. The peak came in the second write, which rewrites the one large file. Reader and writer buffers were not measured separately.
- Smaller batches cost time. The 128-row batches took twice as long as 512-row batches for 300,000 rows. The per-batch SQLite transaction is a likely cause, but this was not isolated.

## Rewrite cost and file count

`WriteMode::Upsert` reads `id`, `_file` and `_row_id` for every live row and checks each ID against the submission's temporary SQLite index. Even a single new Item costs a full key scan. For example, writing ten batches of 1,000 new Items to a table with 1 million rows checks 10,045,000 live IDs in total. Writing the same Items in one call checks 1 million, at the cost of more scratch space.

`WriteMode::Append` skips that scan and leaves existing data files alone. Both modes still validate, spool, index and replay the submission and pay the [manifest read cost](#manifest-reads-per-write). The measurements here are for upsert.

Replacing a row rewrites every data file that holds a matching ID. The cost in bytes follows the touched files, not the touched rows. In the many-file runs, each of 128 files held 4,096 short ID rows, and every other file was touched. Replacing 64 rows (one per touched file) and 131,072 rows (half of the rows in every touched file) both removed 64 files (104.3 MiB) and staged 7 files (104.7 MiB). A follow-up write that replaced one row removed one 8.6 to 15.8 MiB file and staged one or two, so the rolling target also bounds how much a small update rewrites.

These timings include the entire write, not just the ID checks. They exclude verification scans:

| Layout | Replaced rows | Files removed | Write time |
| --- | --- | --- | --- |
| 8 files x 4,096 | 4 | 4 | 0.16 s |
| 8 files x 4,096 | 8,192 | 4 | 1.1 s |
| 32 files x 4,096 | 16 | 16 | 0.45 s |
| 32 files x 4,096 | 32,768 | 16 | 5.6 s |
| 128 files x 4,096 | 64 | 64 | 2.1 s |
| 128 files x 4,096 | 131,072 | 64 | 31.2 s |
| 512 files x 1,024 | 131,072 | 256 | 31.6 s |

The key scan and the commit cannot be timed separately through the public API. Sparse write time grew 2.9 times and then 4.6 times for each fourfold increase in files. Dense time per replaced row rose from 0.14 ms to 0.24 ms as submissions grew from 8,192 to 131,072 rows. At 131,072 replaced rows, a fourfold change in file count did not change the time beyond run-to-run noise. Repeating a case changed its time by up to 15%. Seeding 524,288 rows took 15.9 s as 128 files and 30.5 s as 512 files. Without verification, the 128-file runs peaked at 43.7 MiB (sparse) and 48.8 MiB (dense) of RSS. System CPU time was well above user CPU time in the dense runs (22 s against 8 s), and it was not attributed to a cause.

### Choosing Item IDs

If you control a new ID scheme and expect to group files by a stable partition key, consider putting that key first. For example, `53MPR_S2B_…` keeps IDs for tile `53MPR` together in lexical order across satellites. With `S2B_53MPR_…`, a file containing both S2B and S2C observations can span many unrelated tiles in ID order.

A reader checking file minimum and maximum IDs can skip more files when their ranges overlap little and updates target only a few ranges. **This does not speed up icestac upserts today.** The writer scans every live ID, including across partitions. Keep existing canonical IDs: changing a prefix makes the Item look new.

## Choosing WriterLimits

`WriterLimits` are early guard rails, not enforcement. See `ItemWriter::with_limits`.

- `max_batch_bytes` checks `RecordBatch::get_array_memory_size` of each input batch before normalization. Budget peak RSS as roughly 25 MiB plus 3.5 to 5 times this value, plus Parquet buffers. For the long ID shape, 512 to 8,192 rows per batch (0.55 to 8.8 MB) kept RSS under 65 MiB.
- `max_scratch_bytes` should be your scratch budget for one attempt: the measured multiple of the submission's uncompressed Arrow size from above, with headroom. It is checked after each spooled batch, after the spool is finished and once more after matching, so it overshoots by up to one batch and its index growth. In the test, a limit 5% below the measured 367.1 MiB peak (348.7 MiB) was exceeded at 348.9 MiB, after 3.6 s of a write that took 5.6 to 6.8 s without the limit. No snapshot was added, the scratch root was empty, and the same owner then accepted the next write. Growth of the index after the last check, during the rewrite, is not covered.

Partitioned or sorted writes use a separate DataFusion sort with a 128 MiB tracked memory pool and one open partition writer. The measurements here predate that path. The sort can spill the combined submission and surviving rows from affected files under the attempt directory. `max_scratch_bytes` minus the measured spool and index size at the start of the rewrite sets the spill budget. Without a limit, spill can fill the volume. A sort failure returns `RewriteOrder` before publication. The pool excludes input buffers, Parquet buffers and file descriptors retained for commit.
- Neither limit bounds Parquet row-group buffering, scan buffers or the native add and remove lists. Use the table properties named under Memory for row groups and rolling size, and use process or container limits for RSS.
- There is no file-count limit. The tests covered tables of up to 524,288 rows in up to 512 files and 1.2 million rows in two to three files. Larger tables and file counts are unmeasured.

## Geometry validation

`write` validates every non-null geometry before spooling it, using geo 0.34's validity check, so the cost depends on vertex count. These are single release runs on the same workstation. Each validated one ring in isolation, outside `write`:

| Ring vertices | Time per geometry |
| --- | --- |
| 5 | 0.19 µs |
| 50 | 1.7 µs |
| 1,000 | 33 µs |
| 10,000 | 0.33 ms |
| 100,000 | 3.6 ms |

That is roughly 35 ns per vertex. For comparison, the 300,000-row case above takes about 19 µs per row, so as an estimate (not measured through `write`) a 50-vertex footprint would add about 9% and a 1,000-vertex polygon would add about 1.7 times the per-row time of that case. Larger geometries also make every other per-row step slower, so the relative share is likely lower. With the point geometries of the scale tests, four runs each before and after the check took 5.6 to 5.8 s, with no difference beyond run-to-run noise. Polygons with many holes or MultiPolygons with many parts also run pairwise checks between rings or parts; those were not measured. Search runs the same check on every candidate row it reads.

## Costs found by reading the code

The two limits below come from reading the icestac source and the iceberg-rust revision reviewed at the time (`acf694cc`). They have not been measured, and no figures are given for them.

### Manifest reads per write

Every write loads the table from the catalog and then reads the manifest list and every manifest of the current snapshot, one at a time, before it reads any input ([`inspect`](../crates/icestac/src/writer/rewrite.rs)). Each load creates a new Iceberg `Table` with its own empty metadata cache, so nothing is reused from earlier writes. The key scan and, when IDs match, the removal pass reuse that cache within the write, as far as Iceberg's default 32 MiB cache holds the parsed manifests. The native commit then reloads the table, with a new cache, and reads every manifest again to check that no added file is already live. When rows are replaced, it also walks every data manifest to find the removed files, again from the cache where it fits. So each write reads every manifest from storage at least twice.

The number of manifests grows with the number of past writes. In the reviewed revision, an overwrite keeps the current manifests, rewrites only the manifests that hold a removed file, drops older manifests that have no live files left, and writes one new manifest for the added files (`MergingSnapshotProducer::apply` in `crates/iceberg/src/transaction/snapshot/merging.rs`). It never merges small manifests together. Each write adds at least one manifest, and a manifest leaves the list only when every file it lists has been replaced, so the metadata read by each write grows roughly with the number of earlier writes. `write` does not schedule compaction or merge manifests. Keep external maintenance separate from an active writer.

[`icestac compact`](maintenance.md) uses a separate maintenance crate. Its input-byte and file-count limits apply to a whole partition. Exceeding either defers the partition. Planning can still read all manifests. Sort memory and spill limits don't cover Parquet buffers, total scratch or process memory. The [daily HLS replay](../examples/hls-daily/README.md) uses 512 MiB of tracked sort memory.

### Datetime searches

A `datetime` bound is pushed down to Iceberg only when the table lacks the matching Item endpoint column ([`overlap`](../crates/icestac/src/search/scan.rs)). The query's start bound is compared with `end_datetime` and its end bound with `start_datetime`, falling back to `datetime` when the endpoint is null. When the endpoint column exists, the bound is evaluated after the rows are read, so Iceberg cannot use it to skip files or row groups. On a table with both `start_datetime` and `end_datetime`, the datetime filter alone leaves every data file in the snapshot eligible for scanning. ID and spatial filters can still skip files.

Search reads data files one at a time (`with_data_file_concurrency_limit(1)` in the same file), so read time grows with the number of files that are not skipped.
