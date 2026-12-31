# icestac

The Rust workspace replaces the Python package. `icestac::item_schema` converts a flattened Arrow schema to an Iceberg v3 Item schema. It checks field definitions without reading rows. See the [schema tests](crates/icestac/tests/schema.rs) for examples.

Use `StacCatalog` to manage records and link an Item table to a Collection. Each link stores a name. Use the same spelling across clients: Lakekeeper treats names as case-insensitive, while SQLite can distinguish them. A fresh writer follows the name; an open writer rejects a different table UUID. Share one writer per physical table and exclude other writers and maintenance. Upsert scans live IDs; append assumes new IDs. See the [catalog tests](crates/icestac/tests/catalog.rs) and [writer examples](crates/icestac/tests/writer_equivalence.rs).

`search` reads one Item table snapshot and returns an Arrow stream. Set spatial and datetime constraints on `SearchRequest`. CQL2 filters support scalar comparisons and boolean expressions, not the full pgstac operator set. See [search tests](crates/icestac/tests/search.rs) and [CQL2 examples](crates/icestac/tests/search_cql2.rs).

Use Rust 1.95 or newer. The [workspace](Cargo.toml) pins a fork of iceberg-rust for native geometry support and unreleased write APIs. Run `cargo doc --locked --no-deps --open -p icestac` for the API reference.
