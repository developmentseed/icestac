# Item behavior

## Current Rust scope

Start with the [Rust API examples](../crates/icestac/src/lib.rs) or run `cargo doc --locked --no-deps --open -p icestac`. The Item API takes Arrow batches. The CLI opens local Parquet or Arrow IPC input on your behalf.

### What does table creation check?

[`item_schema`](../crates/icestac/src/schema.rs) converts a flattened Arrow schema to Iceberg v3 without reading a row. It requires string `type`, `id` and `collection`, a struct for `assets` and a list of structs for `links`. The schema must include `geometry` (planar GeoArrow WKB in OGC:CRS84) and a timezone-aware `datetime`. Both can contain nulls. The Iceberg identifier is `id`, but Iceberg doesn't enforce uniqueness.

The Item `links` shape follows the [STAC GeoParquet draft's PR 52 link struct](https://github.com/radiantearth/stac-geoparquet-spec/blob/75a87cdece1d38a8d946900d47ce986ec3680f50/stac-geoparquet-spec.md#link-struct): a list of structs with string `href` and `rel` fields. Producers may declare those fields nullable, but each link needs non-null `href` and `rel` values. Optional `type` and `title` must be strings when present. The writer supplies `type` for its managed `collection` link if the field is declared; all fields except `href`, `rel` and `type` must be nullable so it can add that link. Creation checks the schema, not row values or full STAC semantics.

Catalog and Collection links use typed `href`, `rel`, `type` and `title` fields; extra link members live in a `content` Iceberg VARIANT and are merged back on read. Iceberg VARIANT has a different physical representation from the draft's JSON encoding. Don't assume the catalog table is physically interchangeable with draft STAC GeoParquet.

Use `StacCatalog::create_item_table` for an empty, unpartitioned, unsorted table or `create_item_table_with_options` to choose a layout. [Creation and linking](architecture.md#create-the-table-then-link-it) are separate commits. Bind subsequent inputs to the committed schema. The writer doesn't evolve the schema or layout.

[`ItemTableOptions`](../crates/icestac/src/catalog.rs) supports identity, year, month, day and hour partitions where the source type permits. Sort by one or more stored columns with identity transforms, choosing direction and null placement per key. Layout sources must be top-level booleans, ints, longs, strings, dates or microsecond timestamps. Supply derived keys such as `hilbert_key` on corrections too. A new timestamp can move an Item between months. The writer sorts the incoming rows and survivors from affected files together, leaving other files untouched. That's why [daily appends](../examples/hls-daily/README.md) can overlap.

### What does a write check?

`StacCatalog::item_writer` resolves the linked table once. [`ItemWriter::write`](../crates/icestac/src/writer.rs) takes an owned `RecordBatchReader` and a `WriteMode`. One submission can span many batches but commits in one snapshot.

- [Binding](../crates/icestac/src/binding.rs) checks the input against the table. Each row needs a nonempty ID and the bound Collection ID, not the Iceberg table name. Each incoming Item gets one backlink to that Collection. Non-null geometry must decode and pass validity checks. The writer doesn't validate STAC temporal semantics.
- Both modes reject an empty submission and duplicate IDs across the submission. `InvalidValue` reports a zero-based `input_row`, the row within its batch and the Item ID when available. A bad row prevents publication of the whole submission.
- `Upsert` scans all live IDs and matches them against a local SQLite index. A match replaces the complete Item, not just the supplied changes. The writer rewrites affected files and keeps unrelated rows. Multiple live matches for an incoming ID fail with `DuplicateLiveMatch`.
- `Append` skips the live ID scan. Use it only for new IDs. Replaying an append can create duplicates that search will return.

See [why replacements differ from compaction](iceberg-rust-integration.md#why-two-file-transactions) and [scratch and memory costs](resource-limits.md).

### Who owns a write after cancellation?

Share one `Arc<ItemWriter>` per physical table. Calls through that owner serialize. Another owner, even in the same process, has a separate queue. Use one canonical registered name and exact spelling across aliases; [ownership checks](architecture.md#create-the-table-then-link-it) don't resolve catalog-specific name equivalence. Exclude independent writers, relinking and maintenance for the owner's lifetime. An open writer rejects a table whose UUID changed on reload; a fresh process follows the current link by name.

Dropping a queued future removes it from the queue. An admitted attempt can stop before commit, but a blocking reader must return first. Once commit starts, dropping the future stops you waiting for the result, not the commit. Keep driving the Tokio runtime until admitted work drains, even after dropping the last handle.

A `CommitConflict` means the base was rejected. Start over with a new reader. `CommitUnknown` and `AttemptWorkerLost` block the owner. Keep possible outputs and reconcile the catalog state before replacing it. Don't assume a cancelled call rolled back or retry an uncertain append. See the [cancellation and commit outcome tests](../crates/icestac/src/writer/tests/integration/outcomes.rs).

For reads, [follow a search](iceberg-rust-integration.md#follow-a-search). Search uses the snapshot of the supplied table and returns an Arrow stream. CQL2 Text and JSON support scalar comparisons, `AND`, `OR`, `NOT`, `IS NULL`, `LIKE`, `BETWEEN` and `IN` over supported strings, booleans, numbers, dates and UTC timestamps. Search checks column names and operand types against the schema before reading files. Numeric types can compare with each other; strings don't coerce to numbers and dates don't coerce to timestamps. Use the request's spatial and datetime fields rather than CQL2 spatial or temporal functions. Case-insensitive functions are unsupported. Parser caveats include large integers and Text escapes; see [`SearchFilter`](../crates/icestac/src/search/request.rs) and the [CQL2 tests](../crates/icestac/tests/search_cql2.rs). This subset is not full CQL2 conformance or pgstac parity.

## Former Python behavior

The retired Python API inferred schemas from nonempty PyArrow or arro3 tables, used binary geometry and supported opt-in schema evolution during replacement, including nested fields. Its tests also covered omitted optional fields, reserved table names and concurrent replacements. Don't use those tests as a Rust compatibility contract. See the [Rust schema tests](../crates/icestac/tests/schema.rs) and [writer equivalence tests](../crates/icestac/tests/writer_equivalence.rs) for current behavior.
