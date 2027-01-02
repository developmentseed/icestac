# Load two months of HLS and replay January

If you load January twice, which files does a reader see? In this example, three loads write three Parquet data files. The current Iceberg snapshot references two of them. We'll follow the files from NASA's `HLSS30_2.0` archive to a DuckDB query over 293,911 STAC Items.

## Run the demo

From the repository root, use Rust 1.95+, Bash and the DuckDB CLI (tested with 2.0.1). Install the DuckDB extensions once:

```sh
duckdb -c 'INSTALL httpfs; INSTALL spatial; INSTALL sqlite; INSTALL iceberg;'
bash examples/hls/run.sh
```

[run.sh](run.sh) builds the release CLI and prints a fresh `target/hls.*` directory. Keep it in place: the SQLite catalog stores absolute paths. Allow several GiB for compilation and writer scratch space. The two source files contain about 57 MiB of metadata. You won't download imagery.

The first build took about 10 minutes on our test machine. With the binary built, the three loads took about 44 seconds in total. DuckDB's progress bars cover preparation, not ingestion. The script prints elapsed time for each load.

The steps below explain what the script already ran. Don't repeat the create and load commands in the same directory. To inspect your Collection, `cd` into the printed directory and run the binary the script built:

```sh
../release/icestac --config icestac.toml collection get HLSS30_2.0
```

## 1. Prepare two monthly files

[prepare.sql](prepare.sql) reads January and February 2026 over HTTPS. DuckDB checks the footprints before writing local Parquet. In this run, one January footprint failed `ST_IsValid`.

```mermaid
flowchart LR
    J["NASA January<br/>146,646 Items"] --> V1{"Valid geometry?"}
    V1 -->|Yes| A["jan.parquet<br/>146,645 rows"]
    V1 -->|No| X["1 row excluded"]
    F["NASA February<br/>147,266 Items"] --> V2{"Valid geometry?"}
    V2 -->|Yes| B["feb.parquet<br/>147,266 rows"]
```

DuckDB adds a spatial sort key to each accepted row:

```sql
ST_Hilbert(geometry, ST_MakeBox2D(ST_Point(-180, -90), ST_Point(180, 90)))::BIGINT AS hilbert_key
```

Use the same world bounds for every month so the keys share a coordinate system. Both NASA files omit `crs` in their GeoParquet metadata, which means OGC:CRS84. The CLI reads them directly. We use DuckDB to filter invalid footprints and add the sort key. `GEOPARQUET_VERSION 'BOTH'` also writes a native Parquet geometry annotation for other readers. Neither file belongs to Iceberg yet.

## 2. Create the catalog and link an empty Item table

`icestac init` creates the root Catalog. `icestac collection add` adds the [HLS Collection](collection.json). Both records live in one Iceberg table, `icestac.catalog`. The next command creates a separate table for Items and adds an `items` link to the Collection:

```sh
icestac table create HLSS30_2.0 --name hlss3020 --schema-from jan.parquet \
    --partition month:datetime --sort hilbert_key \
    --property write.parquet.row-group-size-bytes=44040192
```

```mermaid
flowchart TD
    DB[("SQLite: catalog.db")] -->|registers| C
    DB -->|registers| S
    subgraph C["Iceberg: icestac.catalog"]
        R["Catalog row: hls"] -->|child| H["Collection row: HLSS30_2.0"]
    end
    H -->|"items: ./hlss3020"| S["Iceberg: icestac.hlss3020<br/>0 rows, no data files"]
```

`--schema-from` reads the schema without loading rows. Iceberg derives the partition from each Item's `datetime`, not the NASA directory name. The writer sorts each month by `hilbert_key` and targets 42 MiB per Parquet row group. That's a byte estimate, not a row limit.

## 3. Load January, add February, then replay January

```sh
icestac load HLSS30_2.0 jan.parquet
icestac load HLSS30_2.0 feb.parquet
icestac load HLSS30_2.0 jan.parquet
```

Each command reports `inserted`, `replaced` and `snapshot_id`. Here we label the snapshots in commit order and shorten the file names to A, B and C.

| Load | Inserted | Replaced | Rows in snapshot |
| --- | ---: | ---: | ---: |
| January | 146,645 | 0 | 146,645 |
| February | 147,266 | 0 | 293,911 |
| January again | 0 | 146,645 | 293,911 |

```mermaid
flowchart LR
    S1["1. January"] --> A["A: original January<br/>146,645 rows"]
    S2["2. Add February"] --> A
    S2 --> B["B: February<br/>147,266 rows"]
    S3["3. Replay January<br/>current snapshot"] --> B
    S3 --> C["C: new January<br/>146,645 rows"]
```

Follow the arrows from snapshot 3. The writer reused February's file and replaced January's. File A still exists for older snapshots. Reading every Parquet file in the warehouse would count January twice. Don't use `--append` for replay: it skips matching existing IDs.

## 4. Read the current snapshot

The script runs [verify.sql](verify.sql). To repeat just the checks from the printed demo directory:

```sh
duckdb -bail < ../../examples/hls/verify.sql
```

DuckDB looks up the current `hlss3020` metadata location in SQLite and reads that snapshot with `iceberg_scan`. Here are the results from the same run, with formatting shortened for readability.

```text
utc_month   items   distinct_ids
        1  146645         146645
        2  147266         147266

verification
IDs, timestamps and Hilbert keys match
```

The counts tell you January didn't double. The second check compares `(id, datetime, hilbert_key)` in both directions against the prepared files, including duplicate counts. It also checks that IDs are unique across months. It doesn't compare every nested field.

### Look inside the two live files

We use `parquet_metadata` to get the Hilbert range and bounding box for each row group without reading the Items again. The `bbox` column lists `xmin,ymin,xmax,ymax` across all Items in the group. Here's the first, second and last group of each file:

```text
partition_month  row_group_id  row_group_num_rows  hilbert_min  hilbert_max  bbox
2026-01                     0               13199    201826978    765307018  -180.0,-69.496807,180.0,0.0
2026-01                     1               13185    765307032   1265710611  -179.923197,-44.660429,-55.967204,45.153837
...
2026-01                    11                1459   3641598704   4208571634  2.999688,-55.200558,179.93767,-22.578234
2026-02                     0               13225    201522156    775718410  -180.0,-69.496807,180.0,0.0
2026-02                     1               13207    775788120   1408133183  -179.972351,-44.674478,-66.970899,67.615527
...
2026-02                    11                1853   3639076600   4208612606  2.999689,-55.191939,179.945563,-22.557077
```

```mermaid
flowchart LR
    subgraph C["File C: January, ordered by hilbert_key"]
        G0["Group 0<br/>13,199 rows"] --> G1["Group 1<br/>13,185 rows"] --> M["Groups 2 through 10"] --> T["Group 11<br/>1,459 rows"]
    end
```

January's first group ends at `765307018` and the next starts at `765307032`. Equal keys can span a group boundary. Sorting by Hilbert key doesn't guarantee a tight bounding box: group 0 spans all longitudes in both months. Each month had 12 groups, about 13,200 rows per full group and a smaller final group. Expect these sizes to vary with the data and writer version.

### Find a scene

The last query returns five scenes for tile `13TDE` with less than 20% cloud cover. Here are the first two:

```text
id                                   datetime                    cloud
HLS.S30.T13TDE.2026007T174629.v2.0   2026-01-07 17:52:56.546+00    0.0
HLS.S30.T13TDE.2026007T175751.v2.0   2026-01-07 18:03:17.346+00   12.0
```

Change `T13TDE` or the cloud threshold in [verify.sql](verify.sql) to explore another tile. This query filters the temporary table DuckDB already read into memory, so it doesn't measure Iceberg pruning.
