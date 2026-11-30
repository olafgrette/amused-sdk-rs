# amused-sdk

`amused-sdk` connects your Rust program to Muse through the AMuseD daemon on the same Linux machine. The daemon holds the pairing credentials. Your program connects over a Unix socket and uses the permissions granted to its Linux account. [Set up the AMuseD host](https://github.com/olafgrette/amused#install-on-a-pairing-host).

Use a `Client` with operator access to [send a message and wait for Muse's reply](#chat-turns) or [exchange files with the Muse VM](#vm-files-and-chat-media). To let Muse call your code, implement `Provider` and ask the host administrator to grant your account a command namespace. The quickstart below publishes `demo.ping`. When Muse calls it, your program returns `{"pong": true}`.

## Build a provider

Designing a new integration? The [provider design guide](https://github.com/olafgrette/amused/blob/main/PROVIDER_DEV.md) covers command contracts, account grants, manual and systemd startup, and recovery after a lost reply.

Use Linux with Rust and Cargo 1.85 or newer. Create a binary project.

```sh
cargo new --bin my-provider
cd my-provider
```

Add these entries under `[dependencies]` in the provider's `Cargo.toml`.

```toml
amused-sdk = "0.1"
serde_json = "1"
tokio = { version = "1", features = ["macros", "rt"] }
```

To build against a local SDK checkout, place `amused-sdk-rs/` next to `my-provider/` and use `amused-sdk = { path = "../amused-sdk-rs" }` for the SDK entry.

Replace `src/main.rs` with a provider that publishes one command.

```rust
use amused_sdk::{
    BoxFuture, Client, CommandSpec, Connection, InvokeRequest, Provider, ProviderDescription,
    RpcError,
};
use serde_json::{Value, json};

const COMMAND: &str = "demo.ping";

struct Demo;

impl Provider for Demo {
    fn describe(&self, _: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async {
            let ping = CommandSpec::new("Check whether the demo provider is responding.");
            Ok(ProviderDescription {
                commands: [(COMMAND.into(), ping)].into(),
            })
        })
    }

    fn invoke(&self, request: InvokeRequest, _: Client) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            if request.command != COMMAND {
                return Err(RpcError::new(-32601, "unknown command"));
            }
            Ok(json!({"pong": true}))
        })
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let socket = std::env::args_os()
        .nth(1)
        .ok_or("usage: my-provider SOCKET")?;
    let connection = Connection::connect_provider(socket, Demo).await?;
    connection.wait_closed().await?;
    Ok(())
}
```

Run `cargo build` to compile and generate the provider's `Cargo.lock`. Keep that lockfile and use `cargo build --locked` for subsequent builds. Building requires no running daemon.

To serve `demo.ping`, have the AMuseD administrator grant the provider's Unix account the `demo` namespace in `/etc/amused/providers.json` and reload the daemon's grants. Run the provider under that account, passing the broker's socket path.

```sh
cargo run --locked -- /run/amused/control.sock
```

`connect_provider` completes the handshake and starts dispatching callbacks. Keep the `Connection` alive. The example awaits `wait_closed()` to serve until disconnect and report connection errors. To initiate shutdown yourself, consume the connection with `connection.close().await`.

The SDK sends `hello` automatically to negotiate the protocol version, role and grants. Read `client.hello().namespaces` for the UID's namespace grants at connection time. Implement `Provider::describe` with the complete current catalog. When it changes, call `client.commands_changed().await?` so the broker fetches it again. Query `client.status_get()` to see which commands Muse has acknowledged. During an invocation, return a JSON object for Muse within the supplied `timeout_ms`. The broker binds that call to your connection. A lost reply can leave the caller with an unknown outcome.

## Chat turns

Use `send_chat_turn` when you need both a send acknowledgement and an assistant reply on a side chat. Choose a side-chat ID and keep it for later turns. The broker must grant `chat.lookup`, `chat.subscribe`, `chat.send_text`, and `chat.unsubscribe` to the caller's UID. For the main chat, call `start_chat_turn(&MediaDestination::Main, text, timeout)`. It needs the same grants except `chat.lookup`. The main chat is shared, so the turn attributes only the replies that follow its own message or link to it.

```rust
use std::time::Duration;

let turn = client.send_chat_turn(session_id, text, Duration::from_secs(60)).await?;
println!("Accepted message {}", turn.ack.message_id);
let reply = turn.wait().await?;
println!("{}", reply.text);
```

On the main chat or an existing thread, the SDK waits for subscription readiness before sending. On a new thread, the send creates the thread. Muse can finish the first reply before the subscription opens. Keep the acknowledgement if the wait expires or a catalog reconnect interrupts delivery. The SDK sends the text once. The supplied timeout covers lookup through reply, including time spent waiting for space on the connection.

To show the reply while it streams, read `turn.updates()` before awaiting the result. Each view lists the attributed assistant messages in first-seen order. A message keeps its ID while its text grows and when a full-text correction replaces it. `bound` is false when only event order on a shared chat attributes the message. The follower never waits for this reader. A slow reader skips intermediate views, and the last view carries `end`. On a new side chat, a message whose start arrived before the subscription opened stays `Withheld`, with empty text, until Muse sends its full text. If the turn finishes first, it ends `Incomplete` instead of returning the tail as the reply. A message that a later event links to another user's message becomes `Retracted`, and the turn fails.

```rust
let mut updates = turn.updates();
while let Some(view) = updates.changed().await {
    for message in &view.messages {
        render(&message.id, &message.text, message.state);
    }
    if let Some(end) = view.end {
        println!("turn ended: {end:?}");
    }
}
```

An assistant can finish streaming text before Muse publishes the saved message. After task completion, the turn uses the saved text if it arrives during the three-second quiet period. An ordered stream close preserves a complete, correlated reply. A buffer overflow interrupts the turn because the client can no longer establish which events it missed.

Each subscription buffers up to 64 events and charges their JSON values against a 2 MiB limit. On a busy shared chat, the turn also tracks which assistant message IDs belong to other users. If that history fills, each new reply must link to the acknowledged user message or to an assistant message already attributed to the turn.

For a provider that only needs a receipt, call `client.send_chat_text(session_id, text)` inside its handler. Select the destination explicitly. Muse supplies no originating chat ID in the invocation. To reach the main chat, pass `MediaDestination::Main` to `client.send_chat_text_to` or `client.subscribe_chat_to`. A main-chat acknowledgement carries the main chat's own session ID. Use a UUID for a new side chat; Muse rejects other IDs.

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

For uploads, pass an async reader to `upload_from`. Use `vm_upload` to create a VM file. The same `chat_image` call handles any supported image size.

```rust
let params = TransferOpenParams::chat_image(session, prompt, "image/png", None);
let sent = client.upload_from(params, &mut reader, timeout).await?;
println!("Muse accepted message {}", sent.result["message_id"]);
```

Images up to and including 2 MiB go inline with the prompt. For larger images up to 256 MiB, the SDK uploads the original bytes to `amused/<session-id>/<uuid>.<ext>`, or `amused/main/<uuid>.<ext>` for main chat. It then sends one message to that chat with the VM path followed by the original prompt. The file persists in the VM. The reference, optional filename and prompt must fit together in the 64 KiB message limit.

Inline delivery needs the `chat.image` grant. VM delivery also needs `vm.upload` and `chat.send_text`. For an unknown length, the SDK reads up to 2 MiB plus one byte before it knows which grants apply. Supply the exact length to skip that read.

The image receipt gives the original byte count and Muse's message acknowledgement in `result`. A VM-backed message also includes `result["vm_path"]`. If the upload outcome is unknown, the error identifies the attempted path. If the VM confirms the file but the message fails, `TransferError::ImageMessage` carries the confirmed path and a `ChatSendError` distinguishing a refusal, a local failure and a lost acknowledgement. Inspect an uncertain outcome before retrying. Both steps share the supplied timeout.

`ChatImageWithOptions` and `ChatVoice` take an explicit `MediaDestination` and an optional reply modality. Use `ChatTts` with the assistant message ID to download its speech audio. Replacing an existing VM file requires `VmUploadOverwrite`. The wire limits are 256 MiB for VM files, 2 MiB for inline image and voice input, and 64 MiB for TTS. Direct pipe calls such as `begin_transfer` use the selected wire operation and its limit.

For direct pipe access, call `begin_transfer` with an absolute deadline, then `open` on the returned handle. Once an upload source reaches EOF, close the pipe writer and call `source_done(bytes)`. To cancel a download, keep the reader open through `cancel().await` and `ended().await`, then drop it. Closing the reader earlier can make the broker report a broken pipe. For an upload, close the writer, request cancellation, and wait for the terminal decision. The broker can confirm success if the remote write finished before cancellation. Dropping the handle schedules cleanup on its connection.

After cancellation, handle drop, or deadline expiry, the SDK gives the broker one `ClientConfig::request_timeout` to deliver the missing decision. If that expires, the SDK closes the shared connection. This also interrupts other calls and subscriptions on it. A slow upstream acknowledgement can reach this limit. Allow time for that acknowledgement when choosing a transfer deadline and check an uncertain remote write before retrying.

## SDK development

From an SDK checkout, run `cargo test --locked` to check framing, callback dispatch, chat and file transfers. The sibling `amused/` checkout owns the wire specification and interoperability tests. Those tests build the peers in `examples/` and run them against the Python broker.

## AI disclosure

I built this project with [Orca](https://github.com/stablyai/orca) and used GPT, Claude, Mistral, Muse, and Gemini to help write, test, and review the code.
