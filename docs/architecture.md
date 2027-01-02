# Reading and publishing an icestac catalog

The [SQLite quickstart](../README.md#create-a-stac-catalog) creates two Iceberg tables. One holds the STAC Catalog and its Collections. The other holds the Items for `HLSS30_2.0`. You can load January, correct an Item or compact a month without updating the Collection because its `items` link stores a table name, not a snapshot ID.

```mermaid
flowchart TD
    app["Rust application or icestac CLI"] --> stac["StacCatalog"]
    stac -->|load and commit by name| cat["Iceberg catalog: SQLite or Lakekeeper"]
    cat -->|resolve records table| records
    cat -->|resolve linked name| items
    subgraph warehouse["Warehouse: local files or MinIO"]
        records["icestac.catalog: metadata and Parquet rows"]
        items["icestac.hlss3020: metadata and Parquet rows"]
    end
    records -.->|Collection link: ./hlss3020| items
```

The solid arrows show how the application finds each table. The client reads and writes warehouse files using Iceberg file I/O. The dotted arrow is a value in a Collection row. To follow it, go back to the same Iceberg catalog for a second lookup. With the quickstart's Lakekeeper settings the namespace is `icestac_dev` instead of `icestac`.

## Create the table, then link it

1. Pass an `Arc<dyn iceberg::Catalog>` and the records table identifier to [`StacCatalog::new`](../crates/icestac/src/catalog.rs). `Arc` lets callers share the catalog client. `init` creates the records table and writes the root. Catalogs and Collections share one ID space. A Collection with two parents still occupies one row.
2. `create_item_table_with_options` creates an empty Iceberg table, then commits the Collection's link in the records table. These commits aren't atomic together. If you get `ItemTableNotLinked`, inspect both the registration and the Collection. If the table exists and the link is missing, use `link_item_table` rather than creating another table. [The CLI walkthrough](../README.md#set-up-an-item-table) shows the recovery command.
3. Use `item_table` to resolve the link for a search or `item_writer` to bind a writer to the Collection. Each Collection can link at most one Item table and two Collections can't share it. A name doesn't identify a particular incarnation of a table: `item_table` can't detect a drop and recreation under the same name.

Ownership checks compare table names by exact spelling. Register and use one canonical name, with the same spelling, across all aliases and clients for a physical table. Lakekeeper resolves names case-insensitively; SQLite can distinguish names by case. A different spelling can therefore bypass icestac's ownership checks even when Lakekeeper resolves it to the same table. Exclude independent writers through any alias.

A fresh process follows the Collection's current link by name, including after a table is dropped and recreated. An open writer rejects a changed table UUID on reload rather than writing to the replacement. A records snapshot and an Item snapshot don't form a single cross-table snapshot. Reload the Item table to see later commits. See [Item behavior](item-behavior.md) for writer ownership and [the search path](iceberg-rust-integration.md#follow-a-search) for snapshot reads.

## Follow a Collection to its Items

For example, `HLSS30_2.0` in `icestac.catalog` has this link:

```json
{"rel":"items","type":"application/x-apache-iceberg","href":"./hlss3020"}
```

`./hlss3020` names a table in the same logical namespace. It's an icestac convention, not a URL a generic HTTP client can open. Don't derive the table name from the Collection ID. In contrast, a `parent` link like `#id=archive` targets another row in the same catalog table snapshot.

| Reader chooses | Catalog table entry point | Where to find `hlss3020` |
| --- | --- | --- |
| Iceberg catalog | `icestac.catalog` | Ask that catalog to load `icestac.hlss3020`. |
| Static publication (proposed) | `s3://bucket/stac/catalog.latest.metadata.json` | Open `s3://bucket/stac/hlss3020.latest.metadata.json`. |

The catalog-backed reader sees the committed table state at each lookup. A static reader sees what the publisher last made available. If a catalog lookup fails, report the failure. Falling back to a published copy could hide a failed write or return stale data. A missing Collection, a missing link and an inaccessible table are different failures. None means the search had zero matches.

An Item commit doesn't require editing the Collection. Storing a versioned metadata URL there would require a second commit for every update. Storing a `.latest.metadata.json` URL would tie writers to a publication layout even when nobody publishes the data.

## Who owns each operation?

| Component | Responsibility |
| --- | --- |
| Application or `icestac` CLI | Configure storage, credentials and the Iceberg catalog. Manage records and tables, ingest Items and inspect records with `get` and `list`. The CLI delegates offline compaction to [iceberg-maintenance](maintenance.md#how-the-cli-runs-compaction). |
| `icestac` library | Interpret STAC links, enforce graph rules on writes, resolve table names and read records from a resolved Iceberg table. Validate and write Arrow batches. Search one supplied Item table and stream Arrow batches. |
| `iceberg` and catalog implementations | Load table metadata, plan scans, read files and coordinate commits through the authoritative catalog. |
| `stac` | Supply the STAC object and API request types shared by clients and backends. |

`icestac load` opens the file, resolves a writer with `StacCatalog::item_writer` and passes the Arrow reader to `ItemWriter::write`. On append and upsert, the writer sets one `collection` link on each incoming Item. For the example above the href is `./catalog#id=HLSS30_2.0`: the table name selects the records table in the same namespace and the fragment identifies the Collection. The CLI warns once if the writer replaced existing links.

The Collection's `items` link determines membership for discovery. Unlinking doesn't rewrite Item rows. A retained table can still contain backlinks, so a backlink alone doesn't prove the table is currently linked.

## Proposed rustac integration

There is no icestac search command or rustac backend today. The model for the search integration is rustac's optional `pgstac` backend. Rustac builds a `stac::api::Search` and delegates execution to the backend library. An icestac adapter would resolve the requested Collection, translate supported predicates into `SearchRequest` and call `icestac::search`. A client that already has an Item `Table` can skip discovery. Keep any conversion to a STAC ItemCollection at the adapter boundary so Arrow consumers don't pay for a JSON round trip.

Before implementing that adapter, decide how to handle multiple Collections with different schemas, global ordering, pagination and total result limits. A per-table limit doesn't implement a global limit. We also need to check which writer dependencies a read-only build can omit.

## What publication would guarantee

`.latest.metadata.json` is a proposed publishing convention, not an Iceberg guarantee. A publisher would expose committed metadata for the linked Item tables before exposing the catalog table metadata. Readers still need access to the referenced manifests, data and delete files. Copying metadata alone doesn't make private files public.

Updating several independent URLs doesn't give readers an atomic release across tables. Publication failure, snapshot retention and recovery need a policy before we ship this path. All writes continue through the Iceberg catalog.

See [the Iceberg integration guide](iceberg-rust-integration.md) for the current execution path.
