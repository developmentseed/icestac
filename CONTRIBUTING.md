# Contributing

## Development setup

Install Rust 1.95 or newer, then run from the repository root:

```bash
cargo fmt --check
cargo test --locked -j 2
```

The crate converts Arrow Item schemas to Iceberg schemas and writes Items to existing supported tables. See [README.md](README.md) for the schema and writer requirements and [tests/schema.rs](tests/schema.rs) for schema examples.

## Commits

Pull request titles must use [Conventional Commits](https://www.conventionalcommits.org/).
