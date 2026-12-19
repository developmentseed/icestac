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

Resource use is measured, not guaranteed: `post` is not constant-memory and has no hard limits. [Resource limits](docs/resource-limits.md) has the measurements, the host and the reproduction commands. They come from single local runs and say nothing about remote storage.

- Scratch holds the normalized submission and an ID index, so it grows with the submitted rows, not the table: about 1.3 times the Arrow IPC size (1.06 to 1.3 measured) and far above the final Parquet size.
- Peak RSS stays near 40 to 60 MiB with 512-row batches and 1 MiB row groups. It rises to about 3.5 to 5 times the batch's Arrow size for large batches, and to about 100 MiB or more with the 128 MiB default row groups.
- Rewrite cost follows the touched files, not the touched rows, and every post scans the ID of every live row.
- `WriterLimits` are early guard rails. Set `max_batch_bytes` from your RSS budget and `max_scratch_bytes` to your scratch budget for one attempt. Neither bounds Parquet buffers, and `max_scratch_bytes` is checked only between batches and after matching.

**Prerequisites**

- A private scratch root on a local volume with a quota, sized at least 1.3 times the Arrow IPC size of the largest submission (measured 1.06 to 1.3, about 1.2 times `get_array_memory_size` for the long ID shape), plus headroom for longer IDs and many replaced rows. Add the usage of any other writer that shares the volume.
- A Tokio runtime that keeps driving I/O until admitted work drains, even after a post is cancelled.
- Exclusive ownership of the physical table by one `ItemWriter` shared between callers. For the lifetime of the owner, exclude independent owners (including table aliases), external writes and maintenance (compaction, snapshot expiry, orphan file removal).
- Warehouse storage that can hold the removed files plus the staged files at the same time. Rewritten files keep occupying space until old snapshots are expired, which is maintenance and must happen while no owner is active.

The former Python package and its Item writer have been retired. [Item behavior](docs/item-behavior.md) records behavior covered by the former Python tests and distinguishes it from the current Rust scope.

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup.
