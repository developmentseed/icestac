# icestac

The Rust workspace replaces the Python package. `icestac::item_schema` converts a flattened Arrow schema to an Iceberg v3 Item schema. It checks field definitions without reading rows. See the [schema tests](crates/icestac/tests/schema.rs) for examples.

Use Rust 1.95 or newer. The [workspace](Cargo.toml) pins a fork of iceberg-rust for native geometry support and unreleased write APIs. Run `cargo doc --locked --no-deps --open -p icestac` for the API reference.
