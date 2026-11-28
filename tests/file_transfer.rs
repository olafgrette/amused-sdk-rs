//! High-level file helpers over the SDK Unix control connection and real pipe FDs.

mod common;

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
    ClientConfig, Connection, Error, MediaDestination, PipeDirection, PipeReader, PipeWriter, Role,
    TransferError, TransferOpenParams,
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

struct Peer(AsyncFd<UnixStream>);

impl Peer {
    async fn connect() -> (Self, Connection) {
        let (server, client) = UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let peer = Self(AsyncFd::new(server).unwrap());
        let hello = async {
            let request = peer.request("hello").await;
            peer.result(
                &request,
                json!({"version":1, "role":"client",
                "grants":{"operations":["vm.upload","vm.download","chat.image","chat.voice","chat.tts","status.get"]}}),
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
        let (reader, writer) = make_pipe().unwrap();
        let (send, keep) = if direction == "read" {
            (reader, writer)
        } else {
            (writer, reader)
        };
        let id = request["id"].clone();
        self.result(&request, json!({"transfer":id,"fd":direction}), Some(send))
            .await;
        (id, keep)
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
        TransferOpenParams::chat_image("S1", "image", "image/png", Some(2 * MIB + 1)),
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
            TransferOpenParams::chat_image("S1", "image", "image/png", None),
            2 * MIB,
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
        let mut input = tokio::io::repeat(1).take(limit + 1);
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
