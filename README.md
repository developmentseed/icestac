# icestac

icestac converts flattened STAC Item Arrow schemas to Apache Iceberg v3 schemas and posts Items to existing supported tables.

## Rust schema conversion

`icestac::item_schema(&arrow_schema::Schema)` returns an Iceberg schema without reading rows or accessing a catalog. Use a native Iceberg catalog to create a table.

- `type`, `id` and `collection` must be strings (dictionary encoding is fine), `assets` a struct, and `links` a list of structs with string `href` and `rel` fields. The conversion marks these five columns required and sets `id` as the Iceberg identifier, which does not enforce uniqueness.
- `geometry` and `datetime` must be present but may contain nulls. Supply planar GeoArrow WKB with explicit `OGC:CRS84` metadata and a timezone-aware `datetime` in seconds, milliseconds or microseconds. The target uses native Iceberg geometry and UTC microsecond timestamps.
- Additional columns may use types Iceberg supports. The conversion keeps their declared nullability, assigns fresh IDs including for nested fields, and rejects duplicate field names, top-level Iceberg metadata names, and top-level `_icestac_*` names.

Run `cargo test --locked -j 2` with Rust 1.95 or newer. The crate uses Arrow 60.2 and pins an iceberg-rust fork for native v3 geometry conversion. See [tests/schema.rs](tests/schema.rs) for example Arrow fields and an empty-table round trip.

## Rust Item writes

`ItemWriter::new` binds a native catalog, table identifier and caller-owned private local scratch root. Share one owner per physical table across callers, and exclude independent owners, external writes and maintenance. `post` consumes an owned Arrow record-batch reader, inserts new IDs and fully replaces matching IDs in one snapshot. It returns inserted and replaced counts and the snapshot ID. Tables must already exist, be unpartitioned and unsorted v3 Item tables, and have no live delete files. Schema evolution and table creation are not provided.

Keep the Tokio runtime driving I/O until admitted work drains, even after cancelling a post. On a current-thread runtime, the runtime itself must remain polled. Cancellation does not imply rollback: a commit already started continues. There is no automatic retry or owner reset after an unknown outcome; reconcile externally before replacing an uncertain owner. Scratch is temporary, not a recovery log. Remote recovery remains unverified. See [Resource limits and operational prerequisites](#resource-limits-and-operational-prerequisites) for measured local resource use.

## Resource limits and operational prerequisites

`post` is not constant-memory and has no hard limits. Its resource use is measured, not guaranteed. The figures below come from the ignored scale tests in [tests/writer_scale.rs](tests/writer_scale.rs), one run per case in a fresh process, on one shared workstation: Fedora 44, Linux 7.3.6, btrfs on LUKS, 16 CPUs, 31 GiB RAM, `rustc 1.100.1`, the default `--release` profile, and a local filesystem warehouse with the scratch root on the same volume. Expect other hosts, filesystems and object stores to differ. Remote storage was not measured, and remote recovery remains unverified.

Two row shapes were used. The "long ID" shape has a 256-byte ID repeated in nested link and asset URLs, a WKB point and a timestamp, which is about 1,070 bytes of Arrow memory per row (`get_array_memory_size`). The "short ID" shape has a 10-byte ID and a 512-character pseudorandom title, about 740 bytes of Arrow IPC per row. To reproduce a case:

```bash
SCALE_ROWS=600000 SCALE_BATCH=512 SCALE_VERIFY=0 cargo test --release --locked \
    --test writer_scale larger_than_memory -- --exact --ignored --nocapture
```

Each post prints one `key=value` line. `SCALE_VERIFY=0` skips the verification scans, which otherwise add memory. The test file lists the other variables.

### Scratch

A post spools the normalized submission as an Arrow IPC stream and indexes every ID in SQLite, so scratch grows with the number of submitted rows, not with the size of the table or of the final Parquet files. Peak scratch was 1,283 bytes per row for the long ID shape (989 bytes of IPC plus 294 bytes of SQLite, 23% of the total), the same at 300,000, 600,000 and 1,200,000 rows with 512-row batches (1,293 with 128-row batches, because each batch adds IPC message overhead). That is 1.3 times the IPC size and 1.2 times `get_array_memory_size`:

| Submitted rows | Batch rows | Peak scratch | SQLite share | Post time | Max RSS |
| --- | --- | --- | --- | --- | --- |
| 300,000 | 128 | 369.9 MiB | 84.2 MiB | 11.2 s | 40.6 MiB |
| 300,000 | 512 | 367.1 MiB | 84.2 MiB | 5.8 s | 41.0 MiB |
| 300,000 | 8,192 | 366.3 MiB | 84.2 MiB | 3.7 s | 64.9 MiB |
| 300,000 | 65,536 | 366.2 MiB | 84.2 MiB | 3.7 s | 266.4 MiB |
| 600,000 | 512 | 734.2 MiB | 168.3 MiB | 11.9 s | 49.5 MiB |
| 1,200,000 | 512 | 1,468.8 MiB | 336.6 MiB | 22.5 s | 56.8 MiB |

Each submission also replaced one row. The Parquet output was 5.7 MiB for the 300,000 row case and 22.6 MiB for the 1,200,000 row case, so scratch was about 65 times the final data because the IDs and nested URLs compress well. Size scratch from the uncompressed Arrow size of the submission, not from its Parquet size.

The SQLite share depends on ID length. The short ID shape used 741 bytes of IPC and 44 bytes of SQLite per row (6%) when inserting, 1.06 times the IPC size. SQLite also stores the data file path of every replaced row, so a submission that replaced 131,072 existing rows and inserted one grew its index to 227 bytes per row (23% of 971 bytes per row). The warehouse paths in that run were roughly 160 characters, an estimate. Plan for up to 1.3 times the IPC size, and more for longer IDs or paths.

The sampler that reports `peak_scratch_bytes` polls file lengths about every 10 ms, so these figures are approximate. SQLite pages that are still in its 4 MiB cache are not counted until they are written.

### Memory

Max RSS is the figure from `/usr/bin/time -v` with the verification scans off, so it includes seeding and the second post. A fresh test process sits at about 24 MiB before the first post starts. These runs used a 1 MiB Parquet row-group target and 16 MiB rolling target through the table properties `write.parquet.row-group-size-bytes` and `write.target-file-size-bytes`.

- Row count had a small effect: 41.0, 49.5 and 56.8 MiB at 300,000, 600,000 and 1,200,000 rows with 512-row batches.
- Batch size mattered once batches were large. Normalization makes a copy of each input batch. Peak RSS rose to 64.9 MiB with 8.8 MB batches and 266 MiB with 70 MB batches, which is roughly 3.5 to 5 times the batch's Arrow size above the baseline. A 512-row batch of these rows was 0.55 MB, and 128-row and 512-row batches had the same RSS.
- The Parquet row-group target mattered. With the table defaults (128 MiB row groups, 512 MiB rolling target), max RSS was 102.3, 102.5 and 118.3 MiB for the same three row counts. The peak came in the second post, which rewrites the one large file. I did not separate reader and writer buffers.
- Smaller batches cost time. The 128-row batches took twice as long as 512-row batches for 300,000 rows. The per-batch SQLite transaction is the likely cause, but this was not isolated.

### Rewrite cost and file count

Replacing a row rewrites every data file that holds a matching ID. The cost in bytes follows the touched files, not the touched rows. In the many-file runs, each of 128 files held 4,096 short ID rows, and every other file was touched. Replacing 64 rows (one per touched file) and 131,072 rows (half of the rows in every touched file) both removed 64 files (104.3 MiB) and staged 7 files (104.7 MiB). A follow-up post that replaced one row removed one 8.6 to 15.8 MiB file and staged one or two, so the rolling target also bounds how much a small update rewrites.

Every post also scans the ID of every live row, and per-row work (spool, index, replay) scales with the submitted rows. These are whole-post times; the verification scans are not timed:

| Layout | Replaced rows | Files removed | Post time |
| --- | --- | --- | --- |
| 8 files x 4,096 | 4 | 4 | 0.16 s |
| 8 files x 4,096 | 8,192 | 4 | 1.1 s |
| 32 files x 4,096 | 16 | 16 | 0.45 s |
| 32 files x 4,096 | 32,768 | 16 | 5.6 s |
| 128 files x 4,096 | 64 | 64 | 2.1 s |
| 128 files x 4,096 | 131,072 | 64 | 31.2 s |
| 512 files x 1,024 | 131,072 | 256 | 31.6 s |

The key scan and the commit cannot be timed separately through the public API. Sparse post time grew 2.9 times and then 4.6 times for each fourfold increase in files. Dense time per replaced row rose from 0.14 ms to 0.24 ms as submissions grew from 8,192 to 131,072 rows. At 131,072 replaced rows, a fourfold change in file count did not change the time beyond run-to-run noise. Repeating a case changed its time by up to 15%. Seeding 524,288 rows took 15.9 s as 128 files and 30.5 s as 512 files. Without verification, the 128-file runs peaked at 43.7 MiB (sparse) and 48.8 MiB (dense) of RSS. System CPU time was well above user CPU time in the dense runs (22 s against 8 s), and I did not attribute it.

### Choosing WriterLimits

`WriterLimits` are early guard rails, not enforcement.

- `max_batch_bytes` checks `RecordBatch::get_array_memory_size` of each input batch before normalization. Budget peak RSS as roughly 25 MiB plus 3.5 to 5 times this value, plus Parquet buffers. For the long ID shape, 512 to 8,192 rows per batch (0.55 to 8.8 MB) kept RSS under 65 MiB.
- `max_scratch_bytes` should be your scratch budget for one attempt: the measured multiple of the submission's uncompressed Arrow size from above, with headroom. It is checked after each spooled batch, after the spool is finished and once more after matching, so it overshoots by up to one batch and its index growth. In the test, a limit 5% below the measured 367.1 MiB peak (348.7 MiB) was exceeded at 348.9 MiB, after 3.6 s of a post that took 5.6 to 6.8 s without the limit. No snapshot was added, the scratch root was empty, and the same owner then accepted the next post. Growth after the last check, during the rewrite, is not covered.
- Neither limit bounds Parquet row-group buffering, scan buffers or the native add and remove lists. Use the table properties above for row groups and rolling size, and use process or container limits for RSS.
- There is no file-count limit. The tests covered tables of up to 524,288 rows in up to 512 files and 1.2 million rows in two to three files. Larger tables and file counts are unmeasured.

### Prerequisites

- A private scratch root on a local volume with a quota, sized at least 1.3 times the Arrow IPC size of the largest submission (measured 1.06 to 1.3, about 1.2 times `get_array_memory_size` for the long ID shape), plus headroom for longer IDs and many replaced rows. Add the usage of any other writer that shares the volume.
- A Tokio runtime that keeps driving I/O until the post returns, as described above.
- Exclusive ownership of the table by one `ItemWriter`, with no external writers or table maintenance (compaction, snapshot expiry or orphan file removal) while an attempt is running.
- Warehouse storage that can hold the removed files plus the staged files at the same time. Until you expire old snapshots, a rewritten file still occupies space.

The former Python package and its Item writer have been retired. [Item behavior](docs/item-behavior.md) records behavior covered by the former Python tests and distinguishes it from the current Rust scope.

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup.
