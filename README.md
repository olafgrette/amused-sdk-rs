# amused-sdk

Rust client and provider SDK for the AMuseD Linux daemon. Providers describe their commands and handle invocations over the daemon's Unix socket. A handler can call the broker on the same connection during an invocation.

From this repository, run `cargo test --locked` to check JSON-RPC framing, callback dispatch, and pipe FD handoffs. The package and crate keep the names `amused-sdk` and `amused_sdk` respectively.

The sibling `amused/` repository owns the wire specification and Python/Rust interoperability suite. That suite builds and runs this repository's `interop_provider` example against the Python broker.

A provider's Unix UID needs a command namespace grant on the broker. `client.hello().namespaces` reports its grants at connection time. Implement `Provider::describe` with the complete current catalog. When it changes, call `client.commands_changed().await?` so the broker fetches it again. Query `client.status_get()` to see which commands Muse has acknowledged. During an invocation, return a JSON object for Muse within the supplied `timeout_ms`. The broker binds that call to your connection. A lost reply can leave the caller with an unknown outcome.
