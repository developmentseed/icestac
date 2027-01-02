# Contributing

## Development setup

Install Rust 1.95.0 with the `rustfmt` and `clippy` components. CI runs these checks from the repository root:

```bash
cargo +1.95.0 fmt --all -- --check
cargo +1.95.0 clippy --locked --all-targets -j 2 -- -D warnings
cargo +1.95.0 test --locked -j 2
RUSTDOCFLAGS="-D warnings" cargo +1.95.0 doc --locked --no-deps -j 2
```

## Trace a change through the workspace

Start with [the architecture diagram](docs/architecture.md) and the [quickstart](README.md#quickstart-choose-an-iceberg-catalog). These integration tests use local fixtures and don't need the NASA inputs or a running REST catalog.

| Crate and entry point | Public behavior to check | Test target |
| --- | --- | --- |
| [`icestac`](crates/icestac/src/lib.rs) | [Recover a failed link and move corrections between monthly partitions](crates/icestac/tests/item_tables.rs) | `cargo test --locked -p icestac --test item_tables` |
| [`icestac-cli`](crates/icestac-cli/src/main.rs) | [Load, correct and append through separate CLI processes](crates/icestac-cli/tests/table/load.rs) | `cargo test --locked -p icestac-cli --test catalog table::load::import_correct_and_append` |
| [`iceberg-maintenance`](crates/iceberg-maintenance/src/lib.rs) | [Distinguish competing attempts after a lost response](crates/iceberg-maintenance/tests/recovery/mod.rs) | `cargo test --locked -p iceberg-maintenance --test native same_work_and_plan_do_not_identify_the_winning_attempt` |

The CLI connects the two libraries. For a [daily replay](examples/hls-daily/README.md), follow `load` into the [Item writer](docs/item-behavior.md) and `compact` into the [maintenance companion](docs/maintenance.md#how-the-cli-runs-compaction). For a read, follow [search planning](docs/iceberg-rust-integration.md#follow-a-search) and the [spatial tests](crates/icestac/tests/search_spatial.rs).

Release Please keeps the workspace on one version. It updates `version.txt`, each crate manifest, and the local packages in `Cargo.lock` (the entries without a `source`) without editing the workspace-only manifest.

## Commits

Pull request titles must use [Conventional Commits](https://www.conventionalcommits.org/).
