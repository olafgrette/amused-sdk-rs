# amused-sdk

Rust client and provider SDK for the AMuseD Linux daemon. Providers describe their commands and handle invocations over the daemon's Unix socket. A handler can call the broker on the same connection during an invocation.

From this repository, run `cargo test --locked` to check JSON-RPC framing, callback dispatch, and pipe FD handoffs. The package and crate keep the names `amused-sdk` and `amused_sdk` respectively.

The sibling `amused/` repository owns the wire specification and Python/Rust interoperability suite. That suite builds and runs this repository's `interop_provider` example against the Python broker.
