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

## VM files and chat media

The broker grants VM file and media operations to the UID configured in `/etc/amused/operator`. The example provider runs under that UID and also has a namespace grant to publish its command. A provider with only a namespace grant can publish commands and call `status.get`. Check `client.granted_operations()` for the operations available to your process.

Use the same client inside a provider callback to download the VM file named in its `source.vm_path` argument. Supply a new local path. The SDK stages the bytes in a private file in the destination directory and preserves its permissions on publication. Publication requires broker confirmation and successful local length and write checks.

```rust
use amused_sdk::TransferOpenParams;
use std::{path::Path, time::Duration};

let receipt = client.download_to_path(
    TransferOpenParams::vm_download("artwork/output.png", None),
    Path::new("output.png"),
    Duration::from_secs(60),
).await?;
println!("Downloaded {} bytes", receipt.bytes);
```

For uploads, pass an async reader to `upload_from`. Use `vm_upload` to create a file or `chat_image` to send one image and its text in a single side-chat message. The transfer receipt contains the VM path or the Muse message acknowledgement in `result`. A VM upload can reach the server as bytes arrive. Image and voice sends require source confirmation first. If control is lost once a remote write is possible, the SDK returns `OutcomeUnknown`. Inspect the destination before deciding whether to send again.

`ChatImageWithOptions` and `ChatVoice` take an explicit `MediaDestination` and an optional reply modality. Use `ChatTts` with the assistant message ID to download its speech audio. Replacing an existing VM file requires `VmUploadOverwrite`. The file helpers and the broker enforce byte limits even when the length is unknown. The limits are 256 MiB for VM files, 2 MiB for image and voice input, and 64 MiB for TTS.

For direct pipe access, call `begin_transfer` with an absolute deadline, then `open` on the returned handle. Once an upload source reaches EOF, close the pipe writer and call `source_done(bytes)`. To cancel a download, keep the reader open through `cancel().await` and `ended().await`, then drop it. Closing the reader earlier can make the broker report a broken pipe. For an upload, close the writer, request cancellation, and wait for the terminal decision. The broker can confirm success if the remote write finished before cancellation. Dropping the handle schedules cleanup on its connection.

After cancellation, handle drop, or deadline expiry, the SDK gives the broker one `ClientConfig::request_timeout` to deliver the missing decision. If that expires, the SDK closes the shared connection. This also interrupts other calls and subscriptions on it. A slow upstream acknowledgement can reach this limit. Allow time for that acknowledgement when choosing a transfer deadline and check an uncertain remote write before retrying.
