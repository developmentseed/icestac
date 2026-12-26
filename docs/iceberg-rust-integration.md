# Where icestac uses iceberg-rust and DataFusion

**Keep the handoff at Arrow record batches for Item search.** We ask iceberg-rust to plan the scan and read Parquet. We use DataFusion to query the resulting stream. The main reason to reconsider that split would be evidence that we spend too much time reading data we could skip. Switching readers would still leave us needing a way to commit an Item replacement in one snapshot.

For contributors trying to drop the fork, start with [`Transaction::overwrite`](#what-we-carry-in-the-fork). That's the change the public Item writer calls. We wrote a separate transaction for a private compaction prototype. The two operations can swap the same files but make different promises to readers.

## Follow a search

Suppose you request just `id` for Items intersecting a polygon, filter on cloud cover and sort by datetime. Returning one column doesn't mean we can read one column.

1. In [search planning](../src/search/mod.rs) we use the current snapshot of the supplied `Table`. We request `geometry` for the intersection, cloud cover for the filter and `datetime` for the sort. We add `id` as a tie-breaker if the requested sort doesn't include it. We pass ID predicates and safe datetime bounds to Iceberg. If an Item can represent an interval, filtering on its `datetime` alone can drop matches. See [overlap planning](../src/search/scan.rs).
2. We ask Iceberg for geometry statistics on the planned file tasks. In [the scan](../src/search/scan.rs) we skip a file only when the bounds rule it out. We read files with missing bounds. Iceberg's Arrow reader consumes the remaining tasks, then icestac checks the actual geometries for XY intersection. We don't trust the Item `bbox` column to do either job.
3. We expose the batches to DataFusion as a [streaming table](../src/search/execution.rs). DataFusion evaluates the remaining datetime conditions and [supported CQL2 expressions](../src/search/filter.rs), sorts, applies the limit and projects back to `id`. The caller gets an Arrow stream and the snapshot ID.

That last step is too late for DataFusion to use Parquet statistics to skip a file based on cloud cover. We could translate a safe subset of CQL2 into Iceberg predicates and keep the full expression as a check. We'd need to test nulls and type conversions: a downstream filter can't recover a row we skipped by mistake.

## How the upstream discussion applies

In [iceberg-rust #1797](https://github.com/apache/iceberg-rust/issues/1797), Bauplan described using Iceberg to prune manifests and handing the read to DataFusion. Spice AI wanted planning primitives so it could use DataFusion's Parquet reader without tying its releases to the bundled provider. We use the planning primitives too, but we hand off **after** the read. We don't use `IcebergTableProvider`.

- **Parallelism and caching.** We set data-file concurrency to one and give DataFusion one input partition. The provider deadlocks and partitioning problems reported in the thread don't explain those settings. We also miss DataFusion's Parquet-specific optimizations. Raising DataFusion's partition count alone won't make Iceberg open more files. The [resource measurements](resource-limits.md) are local, not evidence about object-store latency.
- **Planning versus execution.** The [kernel proposal](https://github.com/apache/iceberg-rust/issues/1817) asks for a choice of execution engine. We already have a useful point to experiment at `plan_files()`. A list of paths would lose information: a replacement reader would have to honor Iceberg field IDs, schema evolution, applicable deletes and task predicates, or reject unsupported cases. The writer also needs file identity and row lineage. A search experiment needn't change the writer.
- **Release and storage dependencies.** The [integration discussion](https://github.com/apache/iceberg-rust/issues/3029) led to [apache/datafusion-iceberg](https://github.com/apache/datafusion-iceberg). Its release schedule doesn't dictate ours, but both sides of our stream still need compatible Arrow types. [Cargo.lock](../Cargo.lock) resolves DataFusion 56.0.0 and Arrow/Parquet 60.2.0. We use Iceberg file I/O for table data. If we switch readers, verify that both clients see the same objects and can refresh credentials before comparing throughput.
- **API complexity and review time.** Contributors described difficulty separating metadata validation from execution. Maintainers pointed to Java interoperability and scarce review time. For us, the practical question is which invariants the transaction checks and which we must check ourselves. The file rewrite below is a good example. A focused upstream test with ordinary rows would be more useful than asking reviewers to understand a STAC writer.

## What we carry in the fork

[Cargo.toml](../Cargo.toml) selects a Git revision, so the crate version `0.10.1` alone doesn't identify the APIs. We pin the fork's [`icestac/main` branch at `f627e3d4`](https://github.com/hrodmn/iceberg-rust/commits/f627e3d4f79eb6c3ec62632650bd2c827e8b0464): [Apache `8fde49e2`](https://github.com/apache/iceberg-rust/commit/8fde49e2e22c20866c4104605422f9fc555d306e) plus the six commits below, one per row except VARIANT, which has two. Each was ported from the revision named in its row, so links identify the code we took, not a guarantee about current PR heads or releases. The PR heads for #3300 and #3778 have moved since.

| Change | Who needs it? | What to check before dropping it |
| --- | --- | --- |
| File overwrite, upstream [#3300](https://github.com/apache/iceberg-rust/pull/3300) at `682de893` | Public `post` and every `StacCatalog` mutation, which swaps all live files of the Catalog and Collection table for one new file. Remove selected live data files and add their replacements in one commit. The same action reports `Append` when we only add files. | Verify missing removal paths fail, unrelated files survive, historical snapshots remain readable and additions alone report `Append`. |
| Whole-table replacement, upstream [#3778](https://github.com/apache/iceberg-rust/pull/3778) at `6a93e962` | No current Item call site. `replace_table` stages a replacement table definition. It doesn't take a list of files to compact. | Nothing in icestac. It can be dropped from the stack without touching the other commits. |
| File rewrite, [our `acf694cc`](https://github.com/hrodmn/iceberg-rust/commit/acf694ccc9ac052175dfef8b63aca3a820f36928) | Private `ItemWriter::compact` only. `rewrite_files` publishes a physical `Replace` snapshot without claiming a logical update. | The prototype still compiles against this API. Isolate it or verify equivalent upstream stale-plan, count and sequence checks before switching. |
| Unshredded VARIANT writes, upstream [#3699](https://github.com/apache/iceberg-rust/pull/3699) at `53747777`, two commits | The [Catalog and Collection table](../src/catalog/schema.rs), which stores `summaries`, `assets`, `item_assets` and leftover members as VARIANT. The [Item schema](../src/schema.rs) still requires struct `assets`. The writer annotates the Parquet group, keeps the Iceberg ID on the group and accounts for both binary leaves without enabling `variant_experimental` across the build. | Check writer close, metrics and nested round trips with an independent reader. Writing VARIANT doesn't establish that DataFusion can query its contents. |
| SQLx 0.9 in the SQL catalog, [our `f627e3d4`](https://github.com/hrodmn/iceberg-rust/commit/f627e3d4f79eb6c3ec62632650bd2c827e8b0464) | Any binary that links the SQL catalog and Item scratch. It lets SQLx and rusqlite share one bundled SQLite. | Check that upstream's SQLx accepts the `libsqlite3-sys` that rusqlite needs, then run the catalog tests and confirm `cargo tree -i libsqlite3-sys` shows one version. |

Native v3 geometry support predates these changes. We use it for schema conversion and file bounds. We didn't add a spatial reader or a DataFusion adapter to the fork.

## SQLite catalog and Item scratch

icestac doesn't depend on a catalog implementation. An application chooses one, and it may choose `iceberg-catalog-sql` from the same fork revision. That crate uses SQLx 0.9.1, while Item scratch uses synchronous rusqlite, so such a binary links two SQLite clients. We pin rusqlite 0.43.0 because it and SQLx 0.9.1 both resolve `libsqlite3-sys` 0.40.0 (bundled SQLite 3.54.1). Don't bump rusqlite alone: 0.44 needs a `libsqlite3-sys` that SQLx 0.9.1 doesn't accept, and Cargo allows only one in a build. A local probe used an Item writer and the SQL catalog in the same binary across three serial processes, and both clients reported the same SQLite build. icestac does not expose a Catalog/Collection API or CLI for this backend yet.

SQLite 3.54.1 includes the [WAL-reset corruption fix](https://sqlite.org/wal.html#walresetbug) and the fix for [RUSTSEC-2026-0459](https://rustsec.org/advisories/RUSTSEC-2026-0459.html). The probe ran with rollback journaling and one process at a time. It does not cover concurrent writers or recovery, so test those before using this backend in production.

## Why two file transactions?

Say a file contains Items A and B. You post a new geometry for A. In [Upsert](../src/writer/rewrite.rs) we scan live IDs, file paths and row IDs, match against incoming IDs using SQLite, and rewrite the affected file. A keeps its row ID but gets a new update sequence. B keeps both. We wrote two rows and removed two rows, **but the data changed**. The [commit guard](../src/writer/guard.rs) uses `overwrite`. In Append mode the caller guarantees new IDs and we skip the match scan. An Iceberg identifier field doesn't enforce uniqueness.

Now consolidate two files without changing any Items. The [private prototype](../src/writer.rs) uses `rewrite_files`. Our fork rejects stale plans, live delete files, missing or ambiguous inputs, live output paths and a change in record count. It carries the starting snapshot's data sequence onto the new files and assigns their file sequence at commit. Those are file-level numbers. The caller must preserve row values and row-level lineage. The A/B example shows why matching counts can't prove that.

For both operations icestac checks the planned base before forwarding a commit. If the catalog might have committed but we lost the acknowledgement, we keep the staged files and require reconciliation. Neither DataFusion nor a process-local writer guard can settle that uncertainty for another process.

## How to revisit the boundary

First run `cargo test --locked -j 4` against the candidate dependency graph. Check [writer equivalence](../tests/writer_equivalence.rs), [commit failures](../src/writer/guard/tests.rs) and [spatial results](../tests/search_spatial.rs). Run the fork's transaction tests separately: Cargo doesn't run dependency tests as part of icestac's suite.

For a reader comparison, use one snapshot and the same projected columns. Compare the current scan with higher native concurrency before changing engines. Then try a DataFusion Parquet scan over equivalent Iceberg tasks. Include selective cloud-cover filters, interval-only Items, missing bounds and a sorted limit. Require the same rows and requested ordering. Measure requests, bytes read, time to first batch, total time and peak memory on the intended storage. That separates the cost of reading one file at a time from the cost of filtering after the read.
