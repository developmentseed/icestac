# icestac

STAC metadata for a large archive changes every day. New scenes arrive, and some older ones get reprocessed. pgstac handles that with a PostgreSQL database. stac-geoparquet files are cheap to read, but they're usually regenerated rather than updated. icestac keeps STAC Items in Apache Iceberg v3 tables instead. Each write commits a new table snapshot atomically, readers query a consistent snapshot, and the data stays in Parquet files on local disk or object storage. There's no icestac service to run. You bring an Iceberg catalog.

icestac is pre-release and under internal review. It isn't production-ready. The Python package and its Item writer are retired; the current library and CLI are Rust. The Rust build pins an iceberg-rust fork with unreleased patches. See the [fork guide](docs/iceberg-rust-integration.md) for the pinned revision and upstream status.

## Three kinds of catalog

Three different things get called a catalog here:

- The **Iceberg catalog** maps table names to their current metadata and commits updates. SQLite and a Lakekeeper REST server are the two we've tested. You configure it.
- A **STAC Catalog** is a row in icestac's records table, alongside your Collections. It isn't an Iceberg namespace. Each Collection can link one Iceberg table that holds its Items.
- The **warehouse** is the storage location, a local directory or an S3 bucket, that holds the Iceberg metadata and Parquet files.

In the SQLite quickstart, the Iceberg catalog resolves `icestac.catalog` (the records table) and `icestac.hlss3020` (the Item table for the `HLSS30_2.0` Collection). Both tables' files live in the warehouse.

Your application configures the Iceberg catalog. In Rust, pass it (`Arc<dyn iceberg::Catalog>`) and the records table identifier to `StacCatalog::new`. The catalog and client need to create, load and update Iceberg v3 tables without losing `geometry` or `variant` fields. The [records schema](crates/icestac/src/catalog/schema.rs) uses geometry for Collection footprints and VARIANT for JSON content such as assets and summaries. Check both types even if you only plan to store a few Collections. Those two types alone don't guarantee that a backend is compatible.

```mermaid
flowchart TD
    app["Application: CLI, STAC API or ingest worker<br/>Configuration, credentials, resource limits and I/O"]
    loader["iceberg-catalog-loader<br/>Builds a catalog from native properties"]
    lib["icestac<br/>Catalogs, Collections, Item writes and search"]
    ice["iceberg-rust<br/>Catalog, tables and file I/O"]
    app -->|Catalog type, properties and storage factory| loader
    loader -->|Configured catalog| app
    app -->|Catalog or table| lib
    loader --> ice
    lib --> ice
```

The [CLI](crates/icestac-cli/) uses `iceberg-catalog-loader` to construct the catalog. Other applications can use a backend's builder directly.

## What works today

The Rust library:

- Keeps Catalogs and Collections in one records table and manages their hierarchy links.
- Creates one Item table per Collection, optionally partitioned by identity or time and sorted by keys the producer supplies, such as a Hilbert index.
- Writes Arrow record batches in one snapshot per write. Upsert replaces Items by ID; append assumes every ID is new. Rows are validated before anything is published.
- Searches one table snapshot by ID, bbox or geometry, datetime and scalar CQL2, with projection, sorting and a limit. Native geometry bounds let it skip files and row groups.

The `icestac` CLI wraps these operations: `init`, `catalog` and `collection` (`add`, `get`, `list`), `table create` and `table link`, `load`, and offline `compact`.

We've tested SQLite with local files, SQLite with MinIO, and Lakekeeper (Iceberg REST) with MinIO. Other REST servers and live AWS are untested.

Not there yet: CLI search, static publication, rustac integration, schema or layout evolution, coordination between independent writers, and search against remote object storage. See [Item behavior](docs/item-behavior.md) for schema checks and the supported CQL2 subset.

## Quickstart: choose an Iceberg catalog

Load a month of NASA's HLS Sentinel-2 STAC metadata, then replay it to see how icestac handles matching Item IDs. Pick one setup below. Only the Iceberg configuration changes between backends.

Run the commands from the repository root in the same shell. You'll need Rust 1.95 or newer, `jq` and the DuckDB CLI (tested with 2.0.1). DuckDB needs internet access to install `httpfs` and `spatial` and read the public GeoParquet file. You won't need NASA credentials or download imagery.

Leave disk space for the build and for temporary files during each load. Even with MinIO, the writer matches IDs on local disk. If your OS temporary directory is small or memory-backed, [set `scratch_root`](#cli-settings) before loading.

Build and install the `icestac` CLI:

```sh
cargo install --locked --path crates/icestac-cli
icestac --help
```

`cargo install` builds an optimized binary and copies it to `~/.cargo/bin`, which needs to be on your `PATH`. Rerun it after pulling changes.

| Iceberg catalog | Where the warehouse files live | Setup |
| --- | --- | --- |
| [SQLite](#sqlite-and-local-files) | Local directory | No services |
| [Lakekeeper](#lakekeeper-and-minio) | MinIO bucket | Docker Compose |

You can also [keep SQLite and move the warehouse to S3](#keep-sqlite-local-and-store-the-warehouse-in-s3). If you have another catalog, check the [CLI settings](#cli-settings) and use a fresh namespace for this walkthrough.

### SQLite and local files

Start with a new `catalog.db` and an empty `warehouse/` under `target/quickstart/`. You can reuse `jan.parquet` from the Lakekeeper walkthrough. Git ignores `target/`, but `cargo clean` deletes it. SQLite keeps track of the tables. Iceberg writes the metadata and Parquet files under `target/quickstart/warehouse/`.

```sh
mkdir -p target/quickstart/warehouse
touch target/quickstart/catalog.db
cat > target/quickstart/icestac.toml <<EOF
storage = "local"

[catalog]
type = "sql"
name = "local"

[catalog.properties]
uri = "sqlite://$PWD/target/quickstart/catalog.db?mode=rw"
warehouse = "$PWD/target/quickstart/warehouse"
"sql.bind-style" = "QMark"
EOF

config=target/quickstart/icestac.toml
```

Continue with [Create a STAC Catalog](#create-a-stac-catalog).

### Lakekeeper and MinIO

The first time, follow the [one-time setup](dev/lakekeeper/README.md#one-time-setup) to start the services and create the `dev` warehouse. The catalog and warehouse survive restarts in Docker volumes. To reconnect, run `docker compose up -d --wait lakekeeper` if the stack is stopped, then select the same [REST configuration](dev/lakekeeper/icestac.toml):

```sh
config=dev/lakekeeper/icestac.toml
```

If you've run the walkthrough before, use `icestac --config "$config" catalog get archive` to inspect the existing root. To start fresh without disturbing those tables, copy the TOML file to `target/quickstart/` (create the directory if needed), change `namespace` to an unused name and set `config` to the copy's path.

For a disposable REST test instead, use the [scripted Lakekeeper example](examples/lakekeeper/README.md). It runs a separate stack.

### Create a STAC Catalog

In the same shell, pass your chosen configuration to every command with `--config "$config"`. Run `init` once per records table. It creates `icestac.catalog` with the SQLite example or `icestac_dev.catalog` with the supplied Lakekeeper configuration.

```sh
icestac --config "$config" init --root-id archive --description 'Local archive'
icestac --config "$config" catalog get archive | jq
```

```json
{
  "type": "Catalog",
  "stac_version": "1.1.0",
  "id": "archive",
  "description": "Local archive",
  "links": [
    {
      "href": "#id=archive",
      "rel": "self"
    },
    {
      "href": "#id=archive",
      "rel": "root"
    }
  ]
}
```

`init` prints `{"root_id":"archive"}`. The second process looks up the table by name and prints the STAC Catalog as JSON. Keep `catalog.name` the same across runs. To choose a different records table, set `namespace` and `table` above `[catalog]` before initialization. Run one writer at a time, even with a REST catalog. A second `init` won't reset the hierarchy.

### Add a Collection

Use the [demo Collection](examples/hls/collection.json) from the two-month HLS example. We'll load just January. Without `--parent`, the CLI adds the Collection under the root.

```sh
icestac --config "$config" collection add examples/hls/collection.json
icestac --config "$config" collection list --parent archive | jq '.[].id'
```

You should see `"HLSS30_2.0"`.

### Prepare January 2026

Use DuckDB to read the public GeoParquet file over HTTPS. `ST_IsValid` excludes invalid footprints. The Hilbert key gives nearby scenes similar sort keys. Keep the same world bounds when preparing future loads.

```sh
mkdir -p target/quickstart
duckdb -bail <<'SQL'
INSTALL httpfs;
INSTALL spatial;
LOAD httpfs;
LOAD spatial;
COPY (
    SELECT *, ST_Hilbert(geometry, ST_MakeBox2D(ST_Point(-180, -90), ST_Point(180, 90)))::BIGINT AS hilbert_key
    FROM read_parquet('https://nasa-maap-data-store.s3.us-west-2.amazonaws.com/file-staging/nasa-map/hls-stac-geoparquet-archive/v2/HLSS30_2.0/year=2026/month=1/HLSS30_2.0-2026-1.parquet', hive_partitioning = false)
    WHERE ST_IsValid(geometry)
) TO 'target/quickstart/jan.parquet' (GEOPARQUET_VERSION 'BOTH', COMPRESSION ZSTD);
SELECT collection, count(*) AS items FROM 'target/quickstart/jan.parquet' GROUP BY collection;
SQL
```

We got 146,645 Items for `HLSS30_2.0`. Use the count you see to check the load below. `target/quickstart/jan.parquet` is local input for either backend, not a file in the Iceberg table.

### Set up an Item table

`table create` reads the schema and links an **empty** table. It doesn't validate or load rows. Partition by month and sort by the key DuckDB added.

For GeoParquet 1.0.0 and 1.1.0 inputs, `table create` and `load` read the `geo` metadata for the top-level `geometry` column. For planar WKB, an omitted `crs` means OGC:CRS84. An explicit `"crs": null` means unknown and is rejected. Explicit PROJJSON must identify OGC:CRS84. The CLI rejects conflicting geometry annotations and never reprojects coordinates. This default doesn't apply to unannotated binary columns, Arrow IPC or the Rust Arrow API.

```sh
icestac --config "$config" table create HLSS30_2.0 --name hlss3020 \
    --schema-from target/quickstart/jan.parquet \
    --partition month:datetime --sort hilbert_key
icestac --config "$config" collection get HLSS30_2.0 | jq '.links[] | select(.rel == "items")'
```

Omit both flags for an unpartitioned, unsorted table. Repeat `--partition TRANSFORM:FIELD` and `--sort FIELD` in key order. Use `identity`, `year`, `month`, `day` or `hour` for partitions. Sort keys are ascending with nulls first.

To tune the Parquet files that Iceberg writes, add `--property write.parquet.row-group-size-bytes=44040192` to `table create`. This is the only supported property. Supply a positive number of bytes (42 MiB here), not a row count. Omit it for Iceberg's default. The [HLS example](examples/hls/README.md) shows how to inspect the resulting row groups.

Check that the `items` link points to `./hlss3020`. Use one canonical registered table name and exact spelling across all aliases and clients; see [table ownership](docs/architecture.md#create-the-table-then-link-it). Creation and linking are separate commits. If the CLI reports an unconfirmed link, inspect the Collection and the Iceberg registration. If `hlss3020` exists but the link is missing, run `icestac --config "$config" table link HLSS30_2.0 hlss3020` to finish setup. You can also use `table link` instead of `table create` for an existing compatible table. Pause writes while icestac checks the table and its `collection` values.

### Load and replay January

Use the Collection ID (`HLSS30_2.0`), not the Iceberg table name (`hlss3020`). Run the same load twice. Each command looks up the current link and submits one file as a single write, even if the file contains multiple batches.

```sh
icestac --config "$config" load HLSS30_2.0 target/quickstart/jan.parquet
icestac --config "$config" load HLSS30_2.0 target/quickstart/jan.parquet
```

We ran this on fresh tables with SQLite/local files and Lakekeeper/MinIO. On each backend we got two different `snapshot_id` values and the same counts:

| Load | `inserted` | `replaced` |
| --- | ---: | ---: |
| January | 146,645 | 0 |
| Replay January | 0 | 146,645 |

`load` defaults to upsert, so the replay replaces matching IDs even though the values haven't changed. For a correction, supply complete replacement rows with `collection` set to `HLSS30_2.0`. A file with duplicate IDs fails. Don't use `--append` for a replay. It skips the check against IDs already in the table and can create duplicates.

Each load also gives every Item one `collection` link back to the Collection's row in the records table, `./catalog#id=HLSS30_2.0`. If your input already has `collection` links that differ or repeat, the writer replaces them and `load` prints one warning on stderr. The HLS input has none, so you won't see the warning here.

Check the current snapshot against DuckDB's count. A dry run lists the live data files and rows per partition without rewriting anything:

```sh
icestac --config "$config" compact HLSS30_2.0 --dry-run --max-input-bytes 1073741824 \
    | jq '.inventory.partitions[] | {files, rows, reason, plan_id}'
```

On both backends January had `files: 1` and `rows: 146645`. The replay replaced the original file, so there weren't multiple files to combine. We got `reason: "skip"` and `plan_id: null`. We didn't apply compaction or compare rows across backends in this walkthrough.

To compare backends, complete the other setup and repeat from [Create a STAC Catalog](#create-a-stac-catalog). Reuse `target/quickstart/jan.parquet` and skip the DuckDB step. Switching configurations doesn't copy any records.

What happens when a new file arrives every day? Follow the [daily HLS replay](examples/hls-daily/README.md).

## Follow a daily archive

Each daily `load --append` adds a small file. Even when each file is sorted by Hilbert key, their key ranges overlap. Compaction rewrites a partition's files into fewer, sorted files. We expect that to let spatial queries skip more data, but we haven't measured it for the daily layout.

The replay splits January and February into 59 daily files, appends them one at a time and compacts every seven days. It keeps the JSON report from every step, so you can see what each compaction round planned and committed. The [two-month walkthrough](examples/hls/README.md) shows which files survive when you replay January after loading February.

### Compact an Item table offline

Daily appends can leave a month of small files with overlapping sort keys. `icestac compact` rewrites one whole partition at a time in an Iceberg `Replace` snapshot and preserves rows and their lineage. Start with a dry run as in [Load and replay January](#load-and-replay-january). Stop writers before applying a plan. [Maintain an Item table](docs/maintenance.md) covers catalog requirements, apply modes, limits, exit codes and recovery.

## Use the CLI with your own data

### Load your own data

Supply a local Arrow IPC file, saved IPC stream or Parquet file with a compatible flattened Item schema. Use `icestac --config "$config" load HLSS30_2.0 new.arrow --append` only when every ID is new. Append skips the live ID check, so replaying a file can create duplicates. If the process stops or you lose the JSON response, inspect the table snapshot before retrying. A write may have committed.

The input formats match `table create`. The locked Parquet build includes Snappy, Gzip, Brotli, LZ4 and Zstandard. For a self-contained SQLite demo without your own files, run the [process test](crates/icestac-cli/tests/table/load.rs). It generates all three encodings, loads A and B, corrects B, adds C and appends D. It checks the snapshot and rows through Rust search after each load.

```sh
cargo test --locked -j 4 -p icestac-cli --test catalog table::load::import_correct_and_append
```

### CLI settings

Each load creates a private scratch directory under the OS temporary directory and cleans it up on normal exit. Upserts can need substantial disk space for ID matching and spill files. If your temporary directory is small or memory-backed, set `scratch_root = "/path/to/scratch"` above `[catalog]`. Create that directory first. An invalid path fails the load without falling back to OS temp. The CLI sets no writer quotas. See [resource limits](docs/resource-limits.md).

Use one catalog per file. Quote dotted TOML keys so Iceberg receives a single property name. All property values must be strings. For environment-only use, omit `--config` and set `ICESTAC_CONFIG_JSON` to the same settings as JSON, for example:

```json
{"storage":"local","catalog":{"type":"sql","name":"local","properties":{"uri":"sqlite:///data/catalog.db?mode=rw","warehouse":"/data/warehouse","sql.bind-style":"QMark"}}}
```

Use your own absolute paths. The CLI rejects mixed configuration sources.

To try another backend, set `catalog.type` to a type supported by the CLI's build of `iceberg-catalog-loader` and put the backend's native settings under `[catalog.properties]`. Choose `local` or `s3` for storage. The CLI needs access to both the catalog and the warehouse. If the loader doesn't include your backend, you can still use a compatible `iceberg::Catalog` implementation from Rust. Before applying compaction plans, check the [catalog requirements](docs/maintenance.md#catalog-requirements).

For a REST catalog instead of SQLite, the [Lakekeeper example](examples/lakekeeper/README.md) creates v3 tables on MinIO, replaces an Item and verifies its geometry with DuckDB. To keep a Lakekeeper catalog running for interactive use, start the root `docker-compose.yml` and follow [the local Lakekeeper setup](dev/lakekeeper/README.md).

### Keep SQLite local and store the warehouse in S3

Start with a separate empty SQLite file and an existing bucket. Save this as `s3.toml`, replacing the database path, bucket, prefix and region:

```toml
storage = "s3"

[catalog]
type = "sql"
name = "local"

[catalog.properties]
uri = "sqlite:///data/s3-catalog.db?mode=rw"
warehouse = "s3://my-bucket/warehouse"
"sql.bind-style" = "QMark"
"s3.region" = "us-west-2"
```

Use `AWS_PROFILE` to select a profile, or export `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary credentials, `AWS_SESSION_TOKEN`. Environment credentials take precedence over profiles. Set the region explicitly as above or use `AWS_REGION` or `AWS_DEFAULT_REGION`.

```sh
export AWS_PROFILE=my-profile
icestac --config s3.toml init --description 'S3 archive'
icestac --config s3.toml catalog get root
```

Back up the SQLite database. It tracks the current metadata location for each table. S3 holds the Iceberg metadata, manifests and Parquet data. Changing `warehouse` does not migrate an existing table.

For a local MinIO server, add `"s3.endpoint" = "http://127.0.0.1:19000"` and `"s3.path-style-access" = "true"` under `[catalog.properties]` and use region `us-east-1`. Use test credentials, not AWS credentials. We've verified environment keys and a named shared-credentials profile against MinIO. We haven't tested live AWS, SSO or role assumption.

### Run the MinIO integration test

From the repo root, start the [disposable MinIO stack](crates/icestac-cli/compose.yaml). Wait for the setup job to create the bucket before running the test. The test uses its own temporary SQLite database and fake credentials. Stopping the stack discards its objects.

```sh
docker compose -f crates/icestac-cli/compose.yaml up -d
docker compose -f crates/icestac-cli/compose.yaml wait setup
cargo test --locked -p icestac-cli --test catalog sqlite_with_minio -- --ignored
docker compose -f crates/icestac-cli/compose.yaml down
```

## Use the library

The `icestac` crate is the same code the CLI uses. Your application supplies an `Arc<dyn iceberg::Catalog>` and passes Arrow record batches in and out. The API docs cover schema conversion, Catalogs and Collections, Item tables and their layout, writes and search, with examples:

```sh
cargo doc --locked --open -p icestac
```

Build the library alone with `cargo build --locked -p icestac`, or test the whole workspace with `cargo test --locked --workspace -j 4`. Run the crate's tests with `cargo test --locked -p icestac -j 8` on Rust 1.95 or newer. The crate uses Arrow 60.2 and iceberg-rust's native v3 geometry conversion from a pinned fork. The [fork patches](docs/iceberg-rust-integration.md#what-we-carry-in-the-fork) include geometry row-group pruning and transaction changes. Good places to start in the tests:

- [schema conversion](crates/icestac/tests/schema.rs)
- [Catalogs and Collections](crates/icestac/tests/catalog.rs) and [Item tables](crates/icestac/tests/item_tables.rs)
- [search](crates/icestac/tests/search.rs), [spatial selection](crates/icestac/tests/search_spatial.rs), [CQL2 filters](crates/icestac/tests/search_cql2.rs) and [sorting and spill](crates/icestac/tests/search_sort.rs)

The library tests use local tables on the in-memory catalog. [CLI tests](crates/icestac-cli/tests/table/mod.rs) cover table creation and link recovery with SQLite and local storage.


## Resource limits and operating rules

Resource use is measured, not guaranteed: `write` is not constant-memory and has no hard limits. Before you run a writer, read [Resource limits](docs/resource-limits.md). It covers scratch space, memory, the cost of replacing rows, and what a writer needs to own the table. The measurements come from single local runs and say nothing about remote storage.

## Where next

- [Reading and publishing an icestac catalog](docs/architecture.md): how readers find Item tables, who owns each operation and where the proposed rustac integration fits.
- [Where icestac uses iceberg-rust and DataFusion](docs/iceberg-rust-integration.md): the search and write paths and the patches we carry in the Iceberg fork.
- [Maintain an Item table](docs/maintenance.md) and [Resource limits](docs/resource-limits.md): operating rules and measured costs.
- [Item behavior](docs/item-behavior.md): behavior covered by the former Python package's tests, and how it differs from the current Rust scope. The Python package and its Item writer have been retired.
- [CONTRIBUTING.md](CONTRIBUTING.md): development setup.
