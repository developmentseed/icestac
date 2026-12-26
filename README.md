# icestac

icestac converts flattened STAC Item Arrow schemas to Apache Iceberg v3 schemas, posts Items and searches existing tables. It also keeps STAC Catalogs and Collections as rows of one Iceberg table.

See [Where icestac uses iceberg-rust and DataFusion](docs/iceberg-rust-integration.md) for the search and write paths and the patches we carry in the Iceberg fork.

## Rust schema conversion

`icestac::item_schema(&arrow_schema::Schema)` returns an Iceberg schema without reading rows or accessing a catalog. Use a native Iceberg catalog to create a table.

- `type`, `id` and `collection` must be strings (dictionary encoding is fine), `assets` a struct, and `links` a list of structs with string `href` and `rel` fields. The conversion marks these five columns required and sets `id` as the Iceberg identifier, which does not enforce uniqueness.
- `geometry` and `datetime` must be present but may contain nulls. Supply planar GeoArrow WKB with explicit `OGC:CRS84` metadata and a timezone-aware `datetime` in seconds, milliseconds or microseconds. The target uses native Iceberg geometry and UTC microsecond timestamps.
- Additional columns may use types Iceberg supports. The conversion keeps their declared nullability, assigns fresh IDs including for nested fields, and rejects duplicate field names, top-level Iceberg metadata names, and top-level `_icestac_*` names.

Run `cargo test --locked -j 2` with Rust 1.95 or newer. The crate uses Arrow 60.2 and pins an iceberg-rust fork for native v3 geometry conversion. See [tests/schema.rs](tests/schema.rs) for example Arrow fields and an empty-table round trip.

## Rust Item search

`search` uses the current schema and snapshot of the `Table` you pass in. Reload the table yourself to see later commits. The result includes the snapshot ID and projected Arrow schema even if no Items match. Request validation happens before file planning. Check for read and execution errors as you consume the stream.

```rust
use futures::TryStreamExt;
use iceberg::table::Table;
use icestac::{SearchRequest, search};
use stac::api::Sortby;

async fn latest(table: &Table) -> icestac::Result<usize> {
    let request = SearchRequest::new()
        .datetime("2024-01-01T00:00:00Z/..")
        .sortby(vec![Sortby::desc("datetime")])
        .limit(100);
    let mut result = search(table, request).await?;
    let mut rows = 0;
    while let Some(batch) = result.batches.try_next().await? {
        rows += batch.num_rows();
    }
    Ok(rows)
}
```

- Field names are exact top-level names, including dots. Sorting is global, with nulls last and ascending `id` as the tie-breaker unless you supply an ID order. Without a sort, the order is unspecified.
- Spatial searches use planar XY intersection. Supply a 2D CRS84 geometry or bbox. A bbox with west greater than east crosses the antimeridian. `post` rejects geometry that search cannot evaluate, but a table written by other means can still hold some, and any search that reads such a row fails the stream.
- Use `SearchFilter::text` or `SearchFilter::json` for scalar CQL2 filters on strings, booleans, numbers, dates and UTC timestamps. Both sides of a comparison must have the same kind: integers and floats compare with each other, but a string never matches a number and a date never matches a timestamp. Mismatches fail before any files are read. The parser can round large integers (for example, `9007199254740993`), leave Text control escapes undecoded or reject backslash-escaped quotes. Use doubled quotes in Text. Floats compare as stored, so a Float32 value written as `0.1` may not equal the literal `0.1`. Spatial, temporal and case-insensitive CQL2 functions return `UnsupportedSearch`, but a CQL2 JSON GeoJSON literal is rejected earlier as `InvalidFilter`. This is not full CQL2 conformance: the Annex A tests that need the prescribed dataset have not been run.
- `search_with_options` accepts per-search budgets. Defaults are 128 MiB of tracked execution memory and 1 GiB of spill. These add up across concurrent searches and do not cap process RSS. Sorting may write Item data to a private directory under the configured scratch root or the system temporary directory. Exhaust or drop the stream to release it.

- Spatial file skipping uses Iceberg geometry bounds only. Item `bbox` columns are never used to select or filter rows, so stale or missing bboxes don't affect results. A file whose geometries are all null has no bounds and is always read.
- A datetime bound skips files only when the table lacks the matching `start_datetime` or `end_datetime` column. Otherwise it is evaluated after the read, so a datetime-only search reads every data file. Files are read one at a time. See [Resource limits](docs/resource-limits.md#datetime-searches).
- Search has only been tested against local tables. Remote object storage is untested.

See the reader integration tests for [projection, filtering and snapshots](tests/search.rs), [spatial selection](tests/search_spatial.rs), [CQL2 filters](tests/search_cql2.rs) and [sorting and spill](tests/search_sort.rs). The ignored CQL2 tests record the known parser discrepancies.

## Rust Item writes

`ItemWriter::new` binds a native catalog, table identifier, Collection ID and caller-owned private local scratch root. Every submitted row's `collection` must equal that ID, which need not match the table name. Share one owner per physical table across callers, and exclude independent owners, external writes and maintenance. `post(reader, mode)` consumes an owned Arrow record-batch reader and returns the inserted and replaced counts and the committed snapshot ID. Pass a mode on each call:

- Use `writer.post(reader, WriteMode::Upsert).await?` if IDs might recur. This is the previous `post(reader)` behavior and the default value of `WriteMode`. It inserts new Items and fully replaces matching Items.
- Use `writer.post(reader, WriteMode::Append).await?` only when you know all IDs are new. It skips the live ID scan and counts every row as inserted. Replaying an append can leave duplicate Items visible to search. A later upsert of a duplicated ID fails with `DuplicateLiveMatch`.

Both modes reject duplicate IDs within a submission, even across batches. Each non-null geometry must be well-formed WKB with closed rings and must pass geo's OGC validity check (no self-intersecting rings, no non-finite coordinates); otherwise the post fails with `InvalidValue` before anything is published. Tables must already exist, be unpartitioned and unsorted v3 Item tables, and have no live delete files. Schema evolution is not provided. `StacCatalog::create_item_table` creates a table with a suitable layout.

Keep the Tokio runtime driving I/O until admitted work drains, even after cancelling a post. On a current-thread runtime, the runtime itself must remain polled. Cancellation does not imply rollback: a commit already started continues. There is no automatic retry or owner reset after an unknown outcome; reconcile externally before replacing an uncertain owner. Scratch is temporary, not a recovery log. Remote recovery remains unverified. See [Resource limits and operational prerequisites](#resource-limits-and-operational-prerequisites) for measured local resource use.

## Rust Catalogs and Collections

`StacCatalog` stores Catalogs and Collections together in one Iceberg v3 table, one row per record, using the 18 columns from the [STAC GeoParquet collections and catalogs draft](https://github.com/radiantearth/stac-geoparquet-spec/blob/75a87cdece1d38a8d946900d47ce986ec3680f50/stac-geoparquet-spec.md#collections-and-catalogs). A STAC Catalog is a row, not an Iceberg namespace. You supply the Iceberg catalog and choose the table name.

```rust
use std::sync::Arc;

use iceberg::{Catalog as IcebergCatalog, NamespaceIdent, TableIdent};
use icestac::StacCatalog;
use stac::{Catalog, Collection};

async fn setup(iceberg: Arc<dyn IcebergCatalog>) -> icestac::Result<()> {
    let table = TableIdent::new(NamespaceIdent::new("icestac".into()), "collections".into());
    let stac = StacCatalog::new(iceberg, table);
    // Creates the namespace and table, then writes the root Catalog.
    stac.init(Catalog::new("root", "Everything we host")).await?;
    stac.create_catalog(Catalog::new("optical", "Optical sensors"), &[]).await?;
    stac.create_collection(Collection::new("sentinel-2-l2a", "Surface reflectance"), &["optical"])
        .await?;
    assert_eq!(stac.list().await?.len(), 3);
    Ok(())
}
```

- Catalogs and Collections share one ID space. `get` and `list` return `stac::Value`.
- The hierarchy lives only in `links`. icestac writes `self`, `root`, `parent` and `child` links as `#id=<percent-encoded id>` fragments that refer to rows of the same table, and adds both sides of a relationship in one commit. Submit records without those four relations; a record that carries one is rejected, even with an external href. Other links are stored as submitted.
- An empty `parents` list places the record under the root. Several parents give one row with several placements.
- A Collection's `extent` is stored unchanged. The `bbox`, `geometry`, `start_datetime` and `end_datetime` columns are query aids derived from the first bounding box and first interval only. `geometry` is null when that box crosses the antimeridian or has no area.
- Records pass through the `stac` models, so a read returns what `stac` would serialize, not the original bytes. An empty `stac_extensions`, `assets` or `item_assets` comes back absent, and extent timestamps come back in UTC.
- Every mutation rewrites the whole table in one commit against the snapshot it read. This suits thousands of records, not millions. A concurrent change fails the commit with `CommitConflict`. After `CommitUnknown`, reload before retrying.

### Item tables

A Collection can link one Iceberg table that holds its Items. The table lives in the same namespace as the Catalog and Collection table and can have any simple name:

```rust
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::RecordBatchReader;
use iceberg::Catalog as IcebergCatalog;
use icestac::{ItemWriter, SearchRequest, StacCatalog, WriteMode, item_schema, search};

async fn load_items(
    iceberg: Arc<dyn IcebergCatalog>,
    stac: &StacCatalog,
    items: impl RecordBatchReader + Send + 'static,
    scratch: PathBuf,
) -> icestac::Result<()> {
    let id = "sentinel-2-l2a";
    let schema = item_schema(&items.schema())?;
    let table = stac.create_item_table(id, "s2_l2a", schema).await?;
    let writer = ItemWriter::new(iceberg, table.identifier().clone(), id, scratch);
    writer.post(items, WriteMode::Upsert).await?;

    // Later, find the table from the Collection ID alone.
    let table = stac.item_table(id).await?;
    let _results = search(&table, SearchRequest::new()).await?;
    Ok(())
}
```

- The link is `{"rel": "items", "type": "application/x-apache-iceberg", "href": "./s2_l2a"}`. The media type is an icestac convention. icestac owns this link; ordinary API `items` links are stored as submitted.
- A Collection links at most one table, and no two Collections share one. Table names may use ASCII letters, digits, `-`, `.`, `_` and `~`.
- `link_item_table` adopts a table you already have. It checks the schema and layout, then reads the whole `collection` column and rejects the table if any Item belongs to another Collection. Don't write to the table while linking it.
- Creating a table and linking it are two Iceberg changes. If the link isn't confirmed, `create_item_table` returns `ItemTableNotLinked` and keeps the empty table. Call `link_item_table` to finish. It is safe to repeat, including after `CommitUnknown`.
- `item_table` returns `NoItemTable` for a Collection without a link and `TableNotFound` when the linked table is gone. It can't detect a table that was dropped and recreated under the same name.

There is no update, delete, reparent or unlink yet. Only local tables on the in-memory catalog are tested. See [tests/catalog.rs](tests/catalog.rs) and [tests/item_tables.rs](tests/item_tables.rs).

## Resource limits and operational prerequisites

Resource use is measured, not guaranteed: `post` is not constant-memory and has no hard limits. [Resource limits](docs/resource-limits.md) has the measurements, the host and the reproduction commands. They come from single local runs and say nothing about remote storage.

- Scratch holds the normalized submission and an ID index, so it grows with the submitted rows, not the table: about 1.3 times the Arrow IPC size (1.06 to 1.3 measured) and far above the final Parquet size.
- Peak RSS stays near 40 to 60 MiB with 512-row batches and 1 MiB row groups. It rises to about 3.5 to 5 times the batch's Arrow size for large batches, and to about 100 MiB or more with the 128 MiB default row groups.
- Upsert scans every live ID even when all incoming IDs are new. Replacements rewrite whole files. See [rewrite cost and file count](docs/resource-limits.md#rewrite-cost-and-file-count).
- Geometry validation costs about 35 ns per vertex, measured in isolation. Simple footprints add little, but polygons with thousands of vertices can dominate post time. See [Geometry validation](docs/resource-limits.md#geometry-validation).
- Every post reads every manifest of the current snapshot at least twice, and the pinned Iceberg overwrite never merges manifests, so this metadata grows with the number of past posts. This comes from reading the code, not from measurement; see [Manifest reads per post](docs/resource-limits.md#manifest-reads-per-post).
- `WriterLimits` are early guard rails. Set `max_batch_bytes` from your RSS budget and `max_scratch_bytes` to your scratch budget for one attempt. Neither bounds Parquet buffers, and `max_scratch_bytes` is checked only between batches and after matching.

**Prerequisites**

- A private scratch root on a local volume with a quota, sized at least 1.3 times the Arrow IPC size of the largest submission (measured 1.06 to 1.3, about 1.2 times `get_array_memory_size` for the long ID shape), plus headroom for longer IDs and many replaced rows. Add the usage of any other writer that shares the volume.
- A Tokio runtime that keeps driving I/O until admitted work drains, even after a post is cancelled.
- Exclusive ownership of the physical table by one `ItemWriter` shared between callers. For the lifetime of the owner, exclude independent owners (including table aliases), external writes and external maintenance (compaction, snapshot expiry, orphan file removal). `post` does not run compaction, and there is no public compaction API.
- Warehouse storage that can hold the removed files plus the staged files at the same time. Rewritten files keep occupying space until old snapshots are expired, which is maintenance and must happen while no owner is active.

The former Python package and its Item writer have been retired. [Item behavior](docs/item-behavior.md) records behavior covered by the former Python tests and distinguishes it from the current Rust scope.

See [CONTRIBUTING.md](CONTRIBUTING.md) for development setup.
