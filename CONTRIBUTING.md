# Contributing

## Development setup

Install Rust 1.95 or newer, then run from the repository root:

```bash
cargo fmt --check
cargo test --locked -j 2
```

The crate converts Arrow Item schemas to Iceberg schemas; it does not write Items. See [README.md](README.md) for the supported schema and [tests/schema.rs](tests/schema.rs) for examples.

## Commits

Pull request titles must use [Conventional Commits](https://www.conventionalcommits.org/).
