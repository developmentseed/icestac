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

Keep the Tokio runtime driving I/O until admitted work drains, even after cancelling a post. On a current-thread runtime, the runtime itself must remain polled. Cancellation does not imply rollback: a commit already started continues. There is no automatic retry or owner reset after an unknown outcome; reconcile externally before replacing an uncertain owner. Scratch is temporary, not a recovery log. Resource limits and remote recovery remain unverified; use a quota-controlled local scratch volume.

The former Python package and its Item writer have been retired. [Item behavior](docs/item-behavior.md) records behavior covered by the former Python tests and distinguishes it from the current Rust scope.

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup.
