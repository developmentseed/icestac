# Contributing

## Development setup

Install Rust 1.95.0 with the `rustfmt` and `clippy` components. CI runs these checks from the repository root:

```bash
cargo +1.95.0 fmt --all -- --check
cargo +1.95.0 clippy --locked --all-targets -j 2 -- -D warnings
cargo +1.95.0 test --locked -j 2
RUSTDOCFLAGS="-D warnings" cargo +1.95.0 doc --locked --no-deps -j 2
```

The crate converts Arrow Item schemas to Iceberg schemas, writes Items to existing supported tables and searches them. See [README.md](README.md) for the schema, writer and search requirements and [tests/schema.rs](tests/schema.rs) for schema examples.

## Commits

Pull request titles must use [Conventional Commits](https://www.conventionalcommits.org/).
