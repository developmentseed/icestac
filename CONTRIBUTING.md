# Contributing

Use Rust 1.95.0 and run the CI checks from the repository root:

```sh
cargo +1.95.0 fmt --all -- --check
cargo +1.95.0 clippy --locked --all-targets -j 2 -- -D warnings
cargo +1.95.0 test --locked -j 2
RUSTDOCFLAGS="-D warnings" cargo +1.95.0 doc --locked --no-deps -j 2
```
