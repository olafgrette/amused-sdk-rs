//! High-level file helpers over the SDK Unix control connection and real pipe FDs.

mod common;

use std::cell::Cell;
use std::collections::HashSet;
use std::fs;
use std::future::{poll_fn, Future};
use std::io;
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use amused_sdk::wire::{make_pipe, recv_frame, send_frame};
use amused_sdk::{
    ChatError, ChatSendError, Client, ClientConfig, Connection, Error, MediaDestination,
    OutputModality, PipeDirection, PipeReader, PipeWriter, Role, TransferError, TransferOpenParams,
};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt, ReadBuf};
use tokio::sync::oneshot;
use tokio::time::timeout;

const GUARD: Duration = Duration::from_secs(5);
const SHORT: Duration = Duration::from_millis(300);
const MIB: u64 = 1024 * 1024;
const INLINE_LIMIT: usize = 2 * MIB as usize;
const CAPTION: &str = "Inspect this image.\nKeep the café sign.";

struct Peer(AsyncFd<UnixStream>);

impl Peer {
    async fn connect() -> (Self, Connection) {
        Self::with_grants(&[
            "vm.upload",
            "vm.download",
            "chat.image",
            "chat.voice",
            "chat.tts",
            "chat.send_text",
            "status.get",
        ])
        .await
    }

    async fn with_grants(operations: &[&str]) -> (Self, Connection) {
        let (server, client) = UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let peer = Self(AsyncFd::new(server).unwrap());
        let hello = async {
            let request = peer.request("hello").await;
            peer.result(
                &request,
                json!({"version":1, "role":"client",
                "grants":{"operations":operations}}),
                None,
            )
            .await;
        };
        let (connection, ()) = tokio::join!(
            Connection::from_stream_with_config(
                client,
                Role::Client,
                None,
                ClientConfig::default()
            ),
            hello,
        );
        (peer, connection.unwrap())
    }

    async fn request(&self, method: &str) -> Value {
        let frame = timeout(GUARD, recv_frame(&self.0))
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {method}"))
            .unwrap()
            .expect("unexpected control EOF");
        assert!(frame.fd.is_none());
        assert_eq!(frame.value["method"], method);
        frame.value
    }

    async fn result(&self, request: &Value, result: Value, fd: Option<OwnedFd>) {
        send_frame(
            &self.0,
            &json!({"jsonrpc":"2.0","id":request["id"],"result":result}),
            fd,
            Some(GUARD),
        )
        .await
        .unwrap();
    }

    async fn open(&self, direction: &str) -> (Value, OwnedFd) {
        let request = self.request("transfer.open").await;
        let fd = self.accept_open(&request, direction).await;
        (request["id"].clone(), fd)
    }

    async fn accept_open(&self, request: &Value, direction: &str) -> OwnedFd {
        let (reader, writer) = make_pipe().unwrap();
        let (send, keep) = if direction == "read" {
            (reader, writer)
        } else {
            (writer, reader)
        };
        self.result(
            request,
            json!({"transfer":request["id"],"fd":direction}),
            Some(send),
        )
        .await;
        keep
    }

    async fn receive_upload(&self, request: &Value, expected: &[u8]) {
        let fd = self.accept_open(request, "write").await;
        let mut bytes = Vec::new();
        let mut pipe = PipeReader::from_owned_fd(fd).unwrap();
        timeout(GUARD, pipe.read_to_end(&mut bytes))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(bytes.len(), expected.len());
        assert!(bytes == expected, "uploaded bytes differ from source");
        assert_eq!(
            self.request("transfer.source_done").await["params"],
            json!({"transfer": request["id"], "bytes": bytes.len()})
        );
    }

    async fn receive_image_file(&self, bytes: &[u8]) -> Value {
        let open = self.request("transfer.open").await;
        assert_eq!(open["params"]["op"], "vm.upload");
        self.receive_upload(&open, bytes).await;
        open
    }

    async fn complete_image_file(&self, open: &Value, bytes: usize) {
        self.ended(
            &open["id"],
            json!({"status":"completed","bytes":bytes,
            "result":{"vm_path":open["params"]["vm_path"]}}),
        )
        .await;
    }

    // Observe the next request in wire order, including any unexpected retry.
    async fn status(&self, client: &Client) {
        let (result, ()) = tokio::join!(client.status_get(), async {
            let status = self.request("status.get").await;
            self.result(&status, json!({}), None).await;
        });
        result.unwrap();
    }

    async fn ended(&self, id: &Value, mut params: Value) {
        params["transfer"] = id.clone();
        send_frame(
            &self.0,
            &json!({"jsonrpc":"2.0","method":"transfer.ended","params":params}),
            None,
            Some(GUARD),
        )
        .await
        .unwrap();
    }

    async fn completed(&self, id: &Value, bytes: usize) {
        self.ended(
            id,
            json!({"status":"completed","bytes":bytes,"result":{"vm_path":"bundle"}}),
        )
        .await;
    }

    async fn cancelled(&self, id: &Value) {
        assert_eq!(
            self.request("transfer.cancel").await["params"],
            json!({"transfer":id})
        );
    }
}

fn voice(expected_bytes: Option<u64>) -> TransferOpenParams {
    TransferOpenParams::ChatVoice {
        destination: MediaDestination::Main,
        text: None,
        device: None,
        output_modality: None,
        expected_bytes,
    }
}

fn tts(expected_bytes: Option<u64>) -> TransferOpenParams {
    TransferOpenParams::ChatTts {
        message_id: "M1".into(),
        expected_bytes,
    }
}

#[tokio::test]
async fn rejects_declared_sizes_over_operation_limits_before_staging_or_dispatch() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    // A directory would fail the output preflight if the size check came later.
    let existing = tempdir().unwrap();
    let mut source = b"untouched".as_slice();
    for params in [
        TransferOpenParams::vm_upload("file", Some(256 * MIB + 1)),
        TransferOpenParams::vm_download("file", Some(256 * MIB + 1)),
        TransferOpenParams::chat_image("S1", "image", "image/png", Some(256 * MIB + 1)),
        voice(Some(2 * MIB + 1)),
        tts(Some(64 * MIB + 1)),
    ] {
        let result = match params.expected_direction() {
            PipeDirection::Read => {
                client
                    .download_to_path(params, existing.path(), GUARD)
                    .await
            }
            PipeDirection::Write => client.upload_from(params, &mut source, GUARD).await,
        };
        assert!(
            matches!(result, Err(TransferError::NotDispatched(Error::Usage(_)))),
            "{result:?}"
        );
    }
    assert_eq!(source, b"untouched");
    let server = async {
        let status = peer.request("status.get").await;
        assert_eq!(status["id"], "p2");
        peer.result(&status, json!({}), None).await;
    };
    let (status, ()) = tokio::join!(client.status_get(), server);
    status.unwrap();
}

#[tokio::test]
async fn undeclared_oversize_uploads_close_at_the_operation_limit() {
    for (params, limit) in [
        (TransferOpenParams::vm_upload("file", None), 256 * MIB),
        (
            TransferOpenParams::chat_image("S1", CAPTION, "image/png", None),
            256 * MIB,
        ),
        (voice(None), 2 * MIB),
    ] {
        let (peer, connection) = Peer::connect().await;
        let client = connection.client();
        let media = limit == 2 * MIB;
        let server = async move {
            let (id, fd) = peer.open("write").await;
            let mut pipe = PipeReader::from_owned_fd(fd).unwrap();
            let received = tokio::io::copy(&mut pipe, &mut tokio::io::sink())
                .await
                .unwrap();
            assert_eq!(received, limit);
            peer.cancelled(&id).await;
            if !media {
                peer.ended(&id, json!({"status":"cancelled","reason":"stopped"}))
                    .await;
            }
            // The staged media send cannot have happened: no source_done was sent.
            drop(peer);
        };
        // Keep the final excess byte in a separate read, including after image lookahead.
        let mut input = tokio::io::repeat(1).take(limit).chain(&b"x"[..]);
        let (upload, ()) = tokio::join!(
            client.upload_from(params, &mut input, Duration::from_secs(30)),
            server,
        );
        assert!(
            matches!(upload, Err(TransferError::Local(Error::PipeIo(ref error))) if error.kind() == io::ErrorKind::InvalidData),
            "{upload:?}"
        );
    }
}

#[tokio::test]
async fn undeclared_oversize_tts_is_cancelled_before_publication() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let destination = dir.path().join("audio");
    let server = async {
        let (id, fd) = peer.open("read").await;
        let mut pipe = PipeWriter::from_owned_fd(fd).unwrap();
        let mut audio = tokio::io::repeat(1).take(64 * MIB + 1);
        tokio::io::copy(&mut audio, &mut pipe).await.unwrap();
        drop(pipe);
        peer.cancelled(&id).await;
        peer.ended(&id, json!({"status":"cancelled","reason":"stopped"}))
            .await;
    };
    let (result, ()) = tokio::join!(
        client.download_to_path(tts(None), &destination, Duration::from_secs(30)),
        server,
    );
    assert!(
        matches!(result, Err(TransferError::Local(Error::PipeIo(ref error))) if error.kind() == io::ErrorKind::InvalidData),
        "{result:?}"
    );
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn media_at_its_exact_ceiling_can_confirm_after_eof() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let bytes = 2 * MIB;
    let server = async {
        let (id, fd) = peer.open("write").await;
        let mut pipe = PipeReader::from_owned_fd(fd).unwrap();
        assert_eq!(
            tokio::io::copy(&mut pipe, &mut tokio::io::sink())
                .await
                .unwrap(),
            bytes
        );
        assert_eq!(
            peer.request("transfer.source_done").await["params"],
            json!({"transfer":id,"bytes":bytes})
        );
        peer.ended(
            &id,
            json!({"status":"completed","bytes":bytes,"result":{"message_id":"M1"}}),
        )
        .await;
    };
    let mut audio = tokio::io::repeat(1).take(bytes);
    let (receipt, ()) = tokio::join!(client.upload_from(voice(None), &mut audio, GUARD), server);
    assert_eq!(receipt.unwrap().bytes, bytes);
}

#[tokio::test]
async fn image_at_the_inline_limit_uses_only_the_image_grant() {
    let (peer, connection) = Peer::with_grants(&["chat.image", "status.get"]).await;
    let client = connection.client();
    let data = vec![0xba; INLINE_LIMIT];
    for expected in [Some(INLINE_LIMIT as u64), None] {
        let params = TransferOpenParams::ChatImageWithOptions {
            destination: MediaDestination::Main,
            text: CAPTION.into(),
            mime: "image/png".into(),
            filename: Some("cover.png".into()),
            output_modality: Some(OutputModality::Voice),
            expected_bytes: expected,
        };
        let mut wire = params.to_json_params();
        let ack = json!({"message_id":"inline","is_thread":false});
        let server = async {
            let open = peer.request("transfer.open").await;
            // An unknown-length source is fully measured before this inline open.
            if expected.is_none() && open["params"].get("expected_bytes").is_some() {
                wire["expected_bytes"] = json!(data.len());
            }
            assert_eq!(open["params"], wire);
            peer.receive_upload(&open, &data).await;
            peer.ended(
                &open["id"],
                json!({"status":"completed","bytes":data.len(),"result":ack}),
            )
            .await;
        };
        let mut source = data.as_slice();
        let (result, ()) = tokio::join!(client.upload_from(params, &mut source, GUARD), server);
        let receipt = result.unwrap();
        assert_eq!(receipt.bytes, data.len() as u64);
        assert_eq!(receipt.result, ack);
        peer.status(&client).await;
    }
}

// The peer inspects this counter before handing the client its upload pipe.
struct CountedSource<'a> {
    remaining: &'a [u8],
    read: &'a Cell<usize>,
}

impl AsyncRead for CountedSource<'_> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let n = dst.remaining().min(self.remaining.len());
        dst.put_slice(&self.remaining[..n]);
        self.remaining = &self.remaining[n..];
        self.read.set(self.read.get() + n);
        Poll::Ready(Ok(()))
    }
}

fn image_uuid<'a>(path: &'a str, folder: &str, ext: &str) -> &'a str {
    let uuid = path
        .strip_prefix(&format!("amused/{folder}/"))
        .unwrap()
        .strip_suffix(&format!(".{ext}"))
        .unwrap();
    assert_eq!(uuid.len(), 36);
    for (index, byte) in uuid.bytes().enumerate() {
        match index {
            8 | 13 | 18 | 23 => assert_eq!(byte, b'-'),
            14 => assert_eq!(byte, b'4'),
            19 => assert!(matches!(
                byte.to_ascii_lowercase(),
                b'8' | b'9' | b'a' | b'b'
            )),
            _ => assert!(byte.is_ascii_hexdigit()),
        }
    }
    uuid
}

#[tokio::test]
async fn large_images_upload_original_bytes_then_send_one_reference() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let data: Vec<u8> = (0..INLINE_LIMIT + 64 * 1024 + 29)
        .map(|i| (i % 251) as u8)
        .collect();
    let mut uuids = HashSet::new();
    for (mime, ext, session, known, modality) in [
        ("image/png", "png", Some("side-1"), true, None),
        (
            "image/jpeg",
            "jpg",
            None,
            false,
            Some(OutputModality::Voice),
        ),
        ("image/gif", "gif", None, true, Some(OutputModality::Text)),
        (
            "image/webp",
            "webp",
            Some("side-2"),
            false,
            Some(OutputModality::Voice),
        ),
    ] {
        let payload = if known {
            &data[..INLINE_LIMIT + 1]
        } else {
            data.as_slice()
        };
        let expected = known.then_some(payload.len() as u64);
        let filename = "folder/cafe\u{301} sketch 🌻.bad";
        let params = if let (Some(id), None) = (session, modality) {
            TransferOpenParams::chat_image(id, CAPTION, mime, expected)
        } else {
            TransferOpenParams::ChatImageWithOptions {
                destination: session.map_or(MediaDestination::Main, |id| {
                    MediaDestination::SideChat(id.into())
                }),
                text: CAPTION.into(),
                mime: mime.into(),
                filename: Some(filename.into()),
                output_modality: modality,
                expected_bytes: expected,
            }
        };
        let read = Cell::new(0);
        let mut source = CountedSource {
            remaining: payload,
            read: &read,
        };
        let server = async {
            let open = peer.request("transfer.open").await;
            assert_eq!(open["params"]["op"], "vm.upload");
            assert_ne!(open["params"]["overwrite"], true);
            assert_eq!(open["params"]["expected_bytes"].as_u64(), expected);
            assert_eq!(read.get(), if known { 0 } else { INLINE_LIMIT + 1 });
            let path = open["params"]["vm_path"].as_str().unwrap();
            let uuid = image_uuid(path, session.unwrap_or("main"), ext);
            assert!(uuids.insert(uuid.to_owned()), "reused UUID {uuid}");
            peer.receive_upload(&open, payload).await;
            peer.status(&client).await;
            peer.complete_image_file(&open, payload.len()).await;
            let chat = peer.request("chat.send_text").await;
            let reference = chat["params"]["text"].as_str().unwrap();
            let (header, caption) = reference.split_once("\n\n").unwrap();
            assert!(header.contains(path));
            assert_eq!(caption, CAPTION);
            if modality.is_some() {
                assert!(header.contains(filename));
            }
            let mut message = match session {
                Some(id) => json!({"session_id":id,"text":reference}),
                None => json!({"main":true,"text":reference}),
            };
            if let Some(modality) = modality {
                message["output_modality"] = json!(modality);
            }
            assert_eq!(chat["params"], message);
            let mut ack = json!({"message_id":"U1","session_id":session,"is_thread":session.is_some(),
                "reply_to_message_id":"M1","extra":{"checked":true}});
            if session.is_none() {
                ack["is_thread"] = Value::Null;
            }
            peer.result(&chat, ack.clone(), None).await;
            ack["vm_path"] = json!(path);
            ack
        };
        let (result, ack) = tokio::join!(client.upload_from(params, &mut source, GUARD), server);
        let receipt = result.unwrap();
        assert_eq!(receipt.bytes, payload.len() as u64);
        assert_eq!(receipt.result, ack);
        peer.status(&client).await;
    }
}

#[tokio::test]
async fn fallback_preflights_each_grant_before_opening_the_vm_upload() {
    let ops = ["chat.image", "chat.send_text", "vm.upload", "status.get"];
    let data = vec![0xa3; INLINE_LIMIT + 19];
    for denied in &ops[..3] {
        let granted: Vec<_> = ops.iter().copied().filter(|op| op != denied).collect();
        let (peer, connection) = Peer::with_grants(&granted).await;
        let client = connection.client();
        for expected in [Some(data.len() as u64), None] {
            let mut source = data.as_slice();
            let result = client
                .upload_from(
                    TransferOpenParams::chat_image("S1", CAPTION, "image/png", expected),
                    &mut source,
                    GUARD,
                )
                .await;
            assert!(
                matches!(result, Err(TransferError::NotDispatched(Error::Denied { ref operation })) if operation == denied),
                "{result:?}"
            );
            if expected.is_some() || *denied == "chat.image" {
                assert_eq!(source.len(), data.len());
            } else {
                assert_eq!(data.len() - source.len(), INLINE_LIMIT + 1);
            }
            peer.status(&client).await;
        }
    }
}

#[tokio::test]
async fn invalid_image_references_leave_the_vm_untouched() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let large_caption = "é".repeat(32 * 1024);
    let oversized_caption = format!("{large_caption}!");
    let long_name = "a".repeat(256);
    let bytes = Some(INLINE_LIMIT as u64 + 1);
    for (id, text, mime, name) in [
        ("../escape", CAPTION, "image/png", None),
        ("S1", CAPTION, "application/pdf", None),
        ("S1", &large_caption, "image/png", None),
        ("S1", &oversized_caption, "image/png", None),
        ("S1", CAPTION, "image/png", Some("")),
        ("S1", CAPTION, "image/png", Some("label\ninjection")),
        ("S1", CAPTION, "image/png", Some("label\u{2028}separator")),
        ("S1", CAPTION, "image/png", Some("label\u{00a0}separator")),
        ("S1", CAPTION, "image/png", Some("label\u{200b}format")),
        ("S1", CAPTION, "image/png", Some("label\u{e000}private")),
        ("S1", CAPTION, "image/png", Some(long_name.as_str())),
    ] {
        for expected_bytes in [bytes, None] {
            // The full-size caption fits inline. Only the VM reference would put it over.
            if expected_bytes.is_none() && text == large_caption {
                continue;
            }
            let params = TransferOpenParams::ChatImageWithOptions {
                destination: MediaDestination::SideChat(id.into()),
                text: text.into(),
                mime: mime.into(),
                filename: name.map(str::to_owned),
                output_modality: None,
                expected_bytes,
            };
            let mut source = b"untouched".as_slice();
            let invalid = client.upload_from(params, &mut source, GUARD);
            tokio::select! {
                result = invalid => assert!(matches!(result, Err(TransferError::NotDispatched(Error::Usage(_)))), "{name:?}: {result:?}"),
                frame = recv_frame(&peer.0) => panic!("invalid input dispatched {frame:?} for {name:?}"),
            }
            assert_eq!(source, b"untouched");
            peer.status(&client).await;
        }
    }
}

#[tokio::test]
async fn disconnect_interrupts_a_stalled_image_size_probe() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let (_writer, mut source) = tokio::io::duplex(1);
    let params = TransferOpenParams::chat_image("S1", CAPTION, "image/png", None);
    let mut upload = Box::pin(client.upload_from(params, &mut source, GUARD));
    poll_fn(|cx| {
        assert!(upload.as_mut().poll(cx).is_pending());
        Poll::Ready(())
    })
    .await;
    drop(peer);
    let _ = connection.wait_closed().await;
    let result = tokio::time::timeout(Duration::from_secs(1), upload)
        .await
        .unwrap();
    assert!(
        matches!(
            result,
            Err(TransferError::NotDispatched(Error::ConnectionClosed))
        ),
        "{result:?}"
    );
}

#[tokio::test]
async fn direct_image_transfers_keep_the_inline_limit_and_operation() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let params =
        TransferOpenParams::chat_image("S1", CAPTION, "image/png", Some(INLINE_LIMIT as u64 + 1));
    assert_eq!(params.byte_limit(), INLINE_LIMIT as u64);
    assert!(matches!(
        client
            .begin_transfer(params.clone(), tokio::time::Instant::now() + GUARD)
            .await,
        Err(TransferError::NotDispatched(Error::Usage(_)))
    ));
    // The raw RPC passes the original operation through for broker validation.
    let server = async {
        let open = peer.request("transfer.open").await;
        assert_eq!(open["params"], params.to_json_params());
        send_frame(
            &peer.0,
            &json!({"jsonrpc":"2.0","id":open["id"],
            "error":{"code":-32010,"message":"inline limit","data":{"kind":"invalid"}}}),
            None,
            Some(GUARD),
        )
        .await
        .unwrap();
    };
    let (result, ()) = tokio::join!(client.open_transfer(params.clone()), server);
    assert!(matches!(result, Err(Error::Rpc(ref e)) if e.code == -32010));
    peer.status(&client).await;
}

#[tokio::test]
async fn unconfirmed_image_files_never_send_a_reference() {
    enum ReceiptFault {
        Lost,
        WrongPath,
        WrongBytes,
    }
    let data = vec![0xaa; INLINE_LIMIT + 1];
    for fault in [
        ReceiptFault::Lost,
        ReceiptFault::WrongPath,
        ReceiptFault::WrongBytes,
    ] {
        let (peer, connection) = Peer::connect().await;
        let client = connection.client();
        let params =
            TransferOpenParams::chat_image("S1", CAPTION, "image/png", Some(data.len() as u64));
        let server = async {
            let open = peer.receive_image_file(&data).await;
            peer.status(&client).await;
            match fault {
                ReceiptFault::Lost => peer
                    .0
                    .get_ref()
                    .shutdown(std::net::Shutdown::Write)
                    .unwrap(),
                ReceiptFault::WrongPath => {
                    peer.ended(
                        &open["id"],
                        json!({"status":"completed",
                    "bytes":data.len(),"result":{"vm_path":"someone-elses-file"}}),
                    )
                    .await
                }
                ReceiptFault::WrongBytes => peer.complete_image_file(&open, data.len() - 1).await,
            }
            open["params"]["vm_path"].as_str().unwrap().to_owned()
        };
        let mut source = data.as_slice();
        let (result, path) = tokio::join!(client.upload_from(params, &mut source, GUARD), server);
        assert!(
            matches!(result, Err(TransferError::OutcomeUnknown(ref reason)) if reason.contains(&path)),
            "{result:?}"
        );
        if !matches!(fault, ReceiptFault::Lost) {
            peer.status(&client).await;
        }
    }
}

#[tokio::test]
async fn a_main_image_message_acknowledged_on_a_side_chat_keeps_the_path() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let data = vec![0; INLINE_LIMIT + 1];
    let params = TransferOpenParams::ChatImageWithOptions {
        destination: MediaDestination::Main,
        text: CAPTION.into(),
        mime: "image/png".into(),
        filename: None,
        output_modality: None,
        expected_bytes: Some(data.len() as u64),
    };
    let server = async {
        let open = peer.receive_image_file(&data).await;
        peer.complete_image_file(&open, data.len()).await;
        let chat = peer.request("chat.send_text").await;
        assert_eq!(chat["params"]["main"], true);
        peer.result(
            &chat,
            json!({"message_id":"U1","session_id":"other","is_thread":true}),
            None,
        )
        .await;
        open["params"]["vm_path"].as_str().unwrap().to_owned()
    };
    let mut source = data.as_slice();
    let (result, path) = tokio::join!(client.upload_from(params, &mut source, GUARD), server);
    assert!(matches!(result, Err(TransferError::ImageMessage {
        vm_path, source: ChatSendError::OutcomeUnknown(ChatError::InvalidResponse(_))
    }) if vm_path == path));
    peer.status(&client).await;
}

#[tokio::test]
async fn image_message_errors_report_confirmed_path_and_chat_outcome() {
    let data = vec![0xfc; INLINE_LIMIT + 1];
    for lost_ack in [false, true] {
        let (peer, connection) = Peer::connect().await;
        let client = connection.client();
        let params = TransferOpenParams::chat_image("S1", CAPTION, "image/png", None);
        let server = async {
            let open = peer.receive_image_file(&data).await;
            peer.complete_image_file(&open, data.len()).await;
            let chat = peer.request("chat.send_text").await;
            if lost_ack {
                peer.0
                    .get_ref()
                    .shutdown(std::net::Shutdown::Write)
                    .unwrap();
            } else {
                send_frame(
                    &peer.0,
                    &json!({"jsonrpc":"2.0","id":chat["id"],"error":{
                    "code":-32000,"message":"refused","data":{"kind":"upstream","status":403}}}),
                    None,
                    Some(GUARD),
                )
                .await
                .unwrap();
            }
            open["params"]["vm_path"].as_str().unwrap().to_owned()
        };
        let mut source = data.as_slice();
        let (result, path) = tokio::join!(client.upload_from(params, &mut source, GUARD), server);
        let Err(TransferError::ImageMessage { vm_path, source }) = result else {
            panic!("expected confirmed upload with failed chat, got {result:?}");
        };
        assert_eq!(vm_path, path);
        if lost_ack {
            assert!(
                matches!(
                    source,
                    ChatSendError::OutcomeUnknown(ChatError::Client(Error::ConnectionClosed))
                ),
                "{source:?}"
            );
        } else {
            assert!(
                matches!(source, ChatSendError::Refused(ref e) if e.data.as_ref().unwrap()["status"] == 403),
                "{source:?}"
            );
            peer.status(&client).await;
        }
    }
}

#[tokio::test]
async fn image_probe_upload_and_chat_ack_share_one_deadline() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let data = vec![0x91; INLINE_LIMIT + 1];
    let (gate, delayed_eof) = tokio::io::duplex(1);
    let mut source = delayed_eof.chain(data.as_slice());
    let budget = Duration::from_millis(1400);
    let start = tokio::time::Instant::now();
    let params = TransferOpenParams::chat_image("S1", CAPTION, "image/png", None);
    let server = async {
        // A late ACK fits a renewed budget after either probe or upload.
        tokio::time::sleep_until(start + Duration::from_millis(550)).await;
        drop(gate);
        let open = peer.receive_image_file(&data).await;
        tokio::time::sleep_until(start + Duration::from_millis(850)).await;
        peer.complete_image_file(&open, data.len()).await;
        let chat = peer.request("chat.send_text").await;
        tokio::time::sleep_until(start + budget + Duration::from_millis(250)).await;
        peer.result(
            &chat,
            json!({"message_id":"late","session_id":"S1","is_thread":true}),
            None,
        )
        .await;
        open["params"]["vm_path"].as_str().unwrap().to_owned()
    };
    let (result, path) = tokio::join!(client.upload_from(params, &mut source, budget), server);
    assert!(
        matches!(result, Err(TransferError::ImageMessage {
        ref vm_path, source: ChatSendError::OutcomeUnknown(ChatError::Client(Error::Timeout)),
    }) if vm_path == &path),
        "{result:?}"
    );
    peer.status(&client).await;
}

#[test]
fn staging_reservations_cover_queued_cancelled_and_unpolled_files() {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .max_blocking_threads(1)
        .build()
        .unwrap()
        .block_on(staging_reservations());
}

async fn staging_reservations() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let tmp = tempdir().unwrap();
    let paths: Vec<_> = (0..4).map(|n| tmp.path().join(n.to_string())).collect();
    let mut calls: Vec<_> = paths
        .iter()
        .enumerate()
        .map(|(i, path)| {
            let timeout = if i == 0 { SHORT } else { GUARD };
            Box::pin(client.download_to_path(
                TransferOpenParams::vm_download("file", None),
                path,
                timeout,
            ))
        })
        .collect();
    let (started, running) = oneshot::channel();
    let (release, gate) = std::sync::mpsc::channel();
    let blocked = tokio::task::spawn_blocking(move || {
        started.send(()).unwrap();
        gate.recv_timeout(GUARD).unwrap();
    });
    running.await.unwrap();
    poll_fn(|cx| {
        for call in &mut calls {
            assert!(call.as_mut().poll(cx).is_pending());
        }
        Poll::Ready(())
    })
    .await;
    drop(calls.pop());
    assert!(matches!(
        calls.remove(0).await,
        Err(TransferError::NotDispatched(Error::Timeout))
    ));
    // Even the two abandoned tasks can still start in the blocking pool. New
    // requests must fail before they queue more work or allocate a wire ID.
    for _ in 0..8 {
        let mut extra = Box::pin(client.download_to_path(
            TransferOpenParams::vm_download("file", None),
            &paths[0],
            GUARD,
        ));
        poll_fn(|cx| {
            assert!(matches!(
                extra.as_mut().poll(cx),
                Poll::Ready(Err(TransferError::NotDispatched(Error::Capacity)))
            ));
            Poll::Ready(())
        })
        .await;
    }
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
    release.send(()).unwrap();
    blocked.await.unwrap();
    // A fence in the single-worker pool observes completion of the staging tasks.
    tokio::task::spawn_blocking(|| ()).await.unwrap();
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 2);
    assert_eq!(client.pending_count(), 0);
    drop(calls);
    assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
    let server = async {
        let req = peer.request("status.get").await;
        assert_eq!(req["id"], "p2");
        peer.result(&req, json!({}), None).await;
    };
    let (status, ()) = tokio::join!(client.status_get(), server);
    status.unwrap();
}

#[tokio::test]
async fn early_terminal_keeps_each_slot_until_its_sink_is_finished() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let mut sinks = Vec::new();
    let mut writers = Vec::new();
    for i in 0..4 {
        let path = dir.path().join(i.to_string());
        let client = client.clone();
        sinks.push(tokio::spawn(async move {
            client
                .download_to_path(TransferOpenParams::vm_download("file", None), &path, GUARD)
                .await
        }));
        let (id, fd) = peer.open("read").await;
        peer.completed(&id, 0).await;
        writers.push(fd);
    }
    let server = async {
        let req = peer.request("status.get").await;
        peer.result(&req, json!({}), None).await;
    };
    let (status, ()) = tokio::join!(client.status_get(), server);
    status.unwrap();
    let extra = client
        .begin_transfer(
            TransferOpenParams::vm_upload("file", None),
            tokio::time::Instant::now() + GUARD,
        )
        .await;
    assert!(
        matches!(extra, Err(TransferError::NotDispatched(Error::Capacity))),
        "{extra:?}"
    );
    drop(writers);
    for sink in sinks {
        assert_eq!(sink.await.unwrap().unwrap().bytes, 0);
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 4);
}

#[tokio::test]
async fn copies_empty_and_large_binary_files_in_both_directions() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    for length in [0, 512 * 1024] {
        let data: Vec<u8> = (0..length).map(|i| (i % 251) as u8).collect();
        let server = async {
            let (id, fd) = peer.open("write").await;
            let mut pipe = PipeReader::from_owned_fd(fd).unwrap();
            let mut uploaded = Vec::new();
            timeout(GUARD, pipe.read_to_end(&mut uploaded))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(uploaded, data);
            assert_eq!(
                peer.request("transfer.source_done").await["params"],
                json!({"transfer":id, "bytes":length})
            );
            peer.completed(&id, length).await;
        };
        let mut source = data.as_slice();
        let (upload, ()) = tokio::join!(
            client.upload_from(
                TransferOpenParams::vm_upload("bundle", Some(length as u64)),
                &mut source,
                GUARD
            ),
            server,
        );
        let receipt = upload.unwrap();
        assert_eq!(receipt.bytes, length as u64);
        assert_eq!(receipt.result["vm_path"], "bundle");

        let destination = dir.path().join(length.to_string());
        let server = async {
            let (id, fd) = peer.open("read").await;
            let mut pipe = PipeWriter::from_owned_fd(fd).unwrap();
            timeout(GUARD, pipe.write_all(&data))
                .await
                .unwrap()
                .unwrap();
            drop(pipe);
            peer.completed(&id, length).await;
        };
        let (download, ()) = tokio::join!(
            client.download_to_path(
                TransferOpenParams::vm_download("bundle", Some(length as u64)),
                &destination,
                GUARD
            ),
            server,
        );
        assert_eq!(download.unwrap().bytes, length as u64);
        assert_eq!(fs::read(&destination).unwrap(), data);
    }
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 2);
}

struct PartialSource(bool);
impl AsyncRead for PartialSource {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        dst: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if self.0 {
            Poll::Ready(Err(io::Error::other("injected source failure")))
        } else {
            self.0 = true;
            dst.put_slice(b"prefix");
            Poll::Ready(Ok(()))
        }
    }
}

#[tokio::test]
async fn partial_source_closes_writer_cancels_and_preserves_unknown_outcome() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let server = async {
        let (id, fd) = peer.open("write").await;
        let mut bytes = Vec::new();
        timeout(
            GUARD,
            PipeReader::from_owned_fd(fd)
                .unwrap()
                .read_to_end(&mut bytes),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(bytes, b"prefix");
        peer.cancelled(&id).await;
        peer.ended(
            &id,
            json!({"status":"outcome_unknown","reason":"VM received a prefix"}),
        )
        .await;
    };
    let mut source = PartialSource(false);
    let (upload, ()) = tokio::join!(
        client.upload_from(
            TransferOpenParams::vm_upload("bundle", None),
            &mut source,
            GUARD
        ),
        server,
    );
    assert!(
        matches!(upload, Err(TransferError::OutcomeUnknown(reason)) if reason.contains("VM received a prefix"))
    );
}

#[tokio::test]
async fn broken_pipe_preserves_late_upstream_rejection() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let server = async {
        let (id, fd) = peer.open("write").await;
        drop(fd);
        peer.cancelled(&id).await;
        peer.ended(&id, json!({"status":"failed","reason":"upstream refused"}))
            .await;
    };
    let mut source = tokio::io::repeat(0).take(1024 * 1024);
    let (upload, ()) = tokio::join!(
        client.upload_from(
            TransferOpenParams::vm_upload("bundle", None),
            &mut source,
            GUARD
        ),
        server,
    );
    assert!(matches!(upload, Err(TransferError::Failed(reason)) if reason == "upstream refused"));
}

#[tokio::test]
async fn upload_with_wrong_length_never_confirms_its_source() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    for (expected, bytes) in [(2, b"".as_slice()), (8, b"abc".as_slice())] {
        let server = async {
            let (id, fd) = peer.open("write").await;
            let mut pipe = PipeReader::from_owned_fd(fd).unwrap();
            let mut got = Vec::new();
            timeout(GUARD, pipe.read_to_end(&mut got))
                .await
                .unwrap()
                .unwrap();
            assert_eq!(got, bytes);
            peer.cancelled(&id).await;
            peer.ended(&id, json!({"status":"cancelled","reason":"stopped"}))
                .await;
        };
        let mut source = b"abc".as_slice();
        let (upload, ()) = tokio::join!(
            client.upload_from(
                TransferOpenParams::vm_upload("bundle", Some(expected)),
                &mut source,
                GUARD
            ),
            server,
        );
        assert!(matches!(upload, Err(TransferError::Local(_))));
    }
}

#[tokio::test]
async fn lost_upload_receipt_is_unknown() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let server = async move {
        let (id, fd) = peer.open("write").await;
        let mut data = Vec::new();
        timeout(
            GUARD,
            PipeReader::from_owned_fd(fd)
                .unwrap()
                .read_to_end(&mut data),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(data, b"abc");
        assert_eq!(
            peer.request("transfer.source_done").await["params"],
            json!({"transfer":id,"bytes":3})
        );
        drop(peer);
    };
    let mut source = b"abc".as_slice();
    let (upload, ()) = tokio::join!(
        client.upload_from(
            TransferOpenParams::vm_upload("bundle", None),
            &mut source,
            GUARD
        ),
        server,
    );
    assert!(matches!(upload, Err(TransferError::OutcomeUnknown(_))));
}

#[tokio::test]
async fn backpressured_upload_times_out_without_source_confirmation() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let server = async {
        let (id, fd) = peer.open("write").await;
        let mut pipe = PipeReader::from_owned_fd(fd).unwrap();
        // Leave the pipe full until the client expires its single deadline.
        peer.cancelled(&id).await;
        let drained = timeout(GUARD, tokio::io::copy(&mut pipe, &mut tokio::io::sink()))
            .await
            .unwrap()
            .unwrap();
        assert!(drained > 0);
        peer.ended(
            &id,
            json!({"status":"outcome_unknown","reason":"lost upstream reply"}),
        )
        .await;
    };
    let mut source = tokio::io::repeat(1);
    let (upload, ()) = tokio::join!(
        client.upload_from(
            TransferOpenParams::vm_upload("bundle", None),
            &mut source,
            SHORT
        ),
        server,
    );
    assert!(matches!(upload, Err(TransferError::OutcomeUnknown(_))));
}

#[tokio::test]
async fn short_download_waits_for_rejection_and_rejects_bad_success_counts() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let path = dir.path().join("file");
    for (expected, terminal) in [
        (
            Some(4),
            json!({"status":"failed","reason":"upstream refused"}),
        ),
        (Some(4), json!({"status":"completed","bytes":3,"result":{}})),
        (None, json!({"status":"completed","bytes":5,"result":{}})),
    ] {
        let failed = terminal["status"] == "failed";
        let server = async {
            let (id, fd) = peer.open("read").await;
            let mut pipe = PipeWriter::from_owned_fd(fd).unwrap();
            pipe.write_all(b"abc").await.unwrap();
            drop(pipe);
            peer.ended(&id, terminal).await;
        };
        let (download, ()) = tokio::join!(
            client.download_to_path(
                TransferOpenParams::vm_download("bundle", expected),
                &path,
                GUARD
            ),
            server,
        );
        if failed {
            assert!(
                matches!(download, Err(TransferError::Failed(reason)) if reason == "upstream refused")
            );
        } else {
            assert!(download.is_err());
        }
        assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    }
}

#[tokio::test]
async fn stalled_download_keeps_control_live_and_times_out_before_publication() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let path = dir.path().join("file");
    let (opened, ready) = oneshot::channel();
    let server = async {
        let (id, fd) = peer.open("read").await;
        // Even a completion receipt cannot substitute for pipe EOF.
        peer.completed(&id, 0).await;
        opened.send(()).unwrap();
        let status = peer.request("status.get").await;
        peer.result(&status, json!({"live":true}), None).await;
        fd
    };
    let status = async {
        ready.await.unwrap();
        assert_eq!(client.status_get().await.unwrap(), json!({"live":true}));
    };
    let (download, _still_open, ()) = tokio::join!(
        client.download_to_path(
            TransferOpenParams::vm_download("bundle", None),
            &path,
            SHORT
        ),
        server,
        status,
    );
    assert!(matches!(
        download,
        Err(TransferError::Interrupted(Error::Timeout))
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn download_eof_without_terminal_times_out_and_removes_staging() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let path = dir.path().join("file");
    let server = async {
        let (_id, fd) = peer.open("read").await;
        drop(fd);
    };
    let (download, ()) = tokio::join!(
        client.download_to_path(
            TransferOpenParams::vm_download("bundle", None),
            &path,
            SHORT
        ),
        server,
    );
    assert!(matches!(
        download,
        Err(TransferError::Interrupted(Error::Timeout))
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn destination_created_during_transfer_wins_publication_race() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let path = dir.path().join("file");
    let server = async {
        let (id, fd) = peer.open("read").await;
        let mut pipe = PipeWriter::from_owned_fd(fd).unwrap();
        pipe.write_all(b"abc").await.unwrap();
        drop(pipe);
        fs::write(&path, b"winner").unwrap();
        peer.completed(&id, 3).await;
    };
    let (download, ()) = tokio::join!(
        client.download_to_path(
            TransferOpenParams::vm_download("bundle", None),
            &path,
            GUARD
        ),
        server,
    );
    assert!(
        matches!(download, Err(TransferError::Local(Error::PipeIo(error))) if error.kind() == io::ErrorKind::AlreadyExists)
    );
    assert_eq!(fs::read(&path).unwrap(), b"winner");
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn dropped_download_unlinks_staging_closes_reader_and_requests_cancel() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let path = dir.path().join("file");
    let job = tokio::spawn(async move {
        client
            .download_to_path(
                TransferOpenParams::vm_download("bundle", None),
                &path,
                GUARD,
            )
            .await
    });
    let (id, fd) = peer.open("read").await;
    job.abort();
    assert!(job.await.unwrap_err().is_cancelled());
    peer.cancelled(&id).await;
    peer.ended(&id, json!({"status":"cancelled","reason":"stopped"}))
        .await;
    let mut writer = PipeWriter::from_owned_fd(fd).unwrap();
    let error = timeout(GUARD, writer.write_all(&[0u8; 128 * 1024]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn wrong_direction_and_existing_output_fail_before_open() {
    let (peer, connection) = Peer::connect().await;
    let client = connection.client();
    let dir = tempdir().unwrap();
    let path = dir.path().join("file");
    let mut source = b"abc".as_slice();
    assert!(matches!(
        client
            .upload_from(
                TransferOpenParams::vm_download("bundle", None),
                &mut source,
                GUARD
            )
            .await,
        Err(TransferError::Local(Error::Usage(_)))
    ));
    assert_eq!(source, b"abc");
    assert!(matches!(
        client
            .download_to_path(TransferOpenParams::vm_upload("bundle", None), &path, GUARD)
            .await,
        Err(TransferError::Local(Error::Usage(_)))
    ));
    assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
    std::os::unix::fs::symlink(dir.path().join("missing"), &path).unwrap();
    assert!(
        matches!(client.download_to_path(TransferOpenParams::vm_download("bundle", None), &path, GUARD).await,
        Err(TransferError::Local(Error::PipeIo(error))) if error.kind() == io::ErrorKind::AlreadyExists)
    );
    let server = async {
        let status = peer.request("status.get").await;
        assert_eq!(status["id"], "p2");
        peer.result(&status, json!({}), None).await;
    };
    let (result, ()) = tokio::join!(client.status_get(), server);
    result.unwrap();
}

#[test]
fn disk_write_failure_after_completed_receipt_discards_staging() {
    common::in_isolated_test(|| {
        // The file-size limit and signal disposition are private to this one test process.
        unsafe {
            assert_ne!(libc::signal(libc::SIGXFSZ, libc::SIG_IGN), libc::SIG_ERR);
            let limit = libc::rlimit {
                rlim_cur: 0,
                rlim_max: 0,
            };
            assert_eq!(libc::setrlimit(libc::RLIMIT_FSIZE, &limit), 0);
        }
        tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap().block_on(async {
            let (peer, connection) = Peer::connect().await;
            let client = connection.client();
            let dir = tempdir().unwrap();
            let path = dir.path().join("file");
            let (receipt_sent, ready) = oneshot::channel();
            let (status_read, processed) = oneshot::channel();
            let server = async {
                let (id, fd) = peer.open("read").await;
                peer.completed(&id, 3).await;
                receipt_sent.send(()).unwrap();
                let status = peer.request("status.get").await;
                peer.result(&status, json!({}), None).await;
                processed.await.unwrap();
                let mut pipe = PipeWriter::from_owned_fd(fd).unwrap();
                pipe.write_all(b"abc").await.unwrap();
            };
            let status = async {
                ready.await.unwrap();
                client.status_get().await.unwrap();
                status_read.send(()).unwrap();
            };
            let (result, (), ()) = tokio::join!(
                client.download_to_path(TransferOpenParams::vm_download("bundle", None), &path, GUARD),
                server, status,
            );
            assert!(matches!(result, Err(TransferError::Local(Error::PipeIo(error))) if error.raw_os_error() == Some(libc::EFBIG)));
            assert_eq!(fs::read_dir(dir.path()).unwrap().count(), 0);
        });
    });
}
