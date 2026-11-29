# AMuseD Rust SDK development

This crate connects Linux clients and command providers to the AMuseD daemon. The daemon owns pairing and defines the [wire contract](https://github.com/olafgrette/amused/blob/main/DESIGN.md#wire-contract). For public API changes, check the re-exports in `src/lib.rs` and the [provider quickstart](README.md#build-a-provider).

## Compatibility

- Keep the library buildable on the minimum Rust version in `Cargo.toml`. Cargo enables dev-dependency features during tests, so also use `cargo check --locked --lib` when changing Tokio features.
- A provider can make a request on the same connection while handling a callback. Keep the socket reader able to process that reply. Match transfer file descriptors to their request IDs even when replies arrive out of order.
- Preserve the distinction between a request that never entered the writer queue and a write that may have reached Muse. Surface an unknown outcome to the caller when the remote effect is uncertain. Automatically retrying could send a second message or repeat an upload.

## How to test

Run the relevant integration target from this repository root, for example `cargo test --locked --test wire_and_client`. The following commands check formatting, run the SDK suite, and lint all targets.

```sh
cargo fmt --check
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
```

For changes to the protocol, also run the affected Python interoperability tests from the daemon checkout. They build the programs in `examples/` as peers. These examples are excluded from the published crate. [Interop setup](https://github.com/olafgrette/amused#develop-and-test)
