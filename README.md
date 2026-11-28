# amused-sdk

Rust client and provider SDK for the AMuseD Linux daemon. Providers describe their commands and handle invocations over the daemon's Unix socket. A handler can call the broker on the same connection during an invocation.

From this repository, run `cargo test --locked` to check JSON-RPC framing, callback dispatch, and pipe FD handoffs. The package and crate keep the names `amused-sdk` and `amused_sdk` respectively.

The sibling `amused/` repository owns the wire specification and Python/Rust interoperability suite. That suite builds and runs this repository's `interop_provider` example against the Python broker.

A provider's Unix UID needs a command namespace grant on the broker. `client.hello().namespaces` reports its grants at connection time. Implement `Provider::describe` with the complete current catalog. When it changes, call `client.commands_changed().await?` so the broker fetches it again. Query `client.status_get()` to see which commands Muse has acknowledged. During an invocation, return a JSON object for Muse within the supplied `timeout_ms`. The broker binds that call to your connection. A lost reply can leave the caller with an unknown outcome.

## Side chats

Use `send_chat_turn` when you need both a send acknowledgement and an assistant reply. Choose a side-chat ID and keep it for later turns. The broker must grant `chat.lookup`, `chat.subscribe`, `chat.send_text`, and `chat.unsubscribe` to the caller's UID.

```rust
use std::time::Duration;

let turn = client.send_chat_turn(session_id, text, Duration::from_secs(60)).await?;
println!("Accepted message {}", turn.ack.message_id);
let reply = turn.wait().await?;
println!("{}", reply.text);
```

On an existing thread, the SDK waits for subscription readiness before sending. On a new thread, the send creates the thread. Muse can finish the first reply before the subscription opens. Keep the acknowledgement if the wait expires or a catalog reconnect interrupts delivery. The SDK sends the text once. The supplied timeout covers lookup through reply, including time spent waiting for space on the connection.

An assistant can finish streaming text before Muse publishes the saved message. After task completion, the turn uses the saved text if it arrives during the three-second quiet period. An ordered stream close preserves a complete, correlated reply. A buffer overflow interrupts the turn because the client can no longer establish which events it missed.

Each subscription buffers up to 64 events and charges their JSON values against a 2 MiB limit. On a busy shared chat, the turn also tracks which assistant message IDs belong to other users. If that history fills, each new reply must link to the acknowledged user message or to an assistant message already attributed to the turn.

For a provider that only needs a receipt, call `client.send_chat_text(session_id, text)` inside its handler. Select the destination explicitly. Muse supplies no originating chat ID in the invocation.
