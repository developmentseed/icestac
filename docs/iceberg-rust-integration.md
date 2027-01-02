# Iceberg dependencies

All three packages inherit the same [workspace pin](../Cargo.toml) to [icestac/apache-refresh](https://github.com/hrodmn/iceberg-rust/commit/f79089b04b5516d6c0b351ace68559a0ebb9606e). The published `iceberg` 0.11.0 uses Arrow 58.4 and lacks the native geometry support we use with Arrow 60.2.

Core writes need [overwrite](https://github.com/apache/iceberg-rust/pull/3300) and [VARIANT writes](https://github.com/apache/iceberg-rust/pull/3699). We also carry patches for the REST table format version, SQLx compatibility and geometry row-group pruning.

The [maintenance crate](../crates/iceberg-maintenance/) uses a separate file rewrite action with snapshot properties and a commit UUID. It preserves logical rows and lineage. Apache's [whole-table replacement](https://github.com/apache/iceberg-rust/pull/3778) serves a different purpose.

Stop writers before compacting. Hold exclusive access through publication and recovery. Use a stable work ID per logical event, and inspect the snapshot history before retrying an unresolved commit. See [recovery tests](../crates/iceberg-maintenance/tests/recovery/mod.rs).
