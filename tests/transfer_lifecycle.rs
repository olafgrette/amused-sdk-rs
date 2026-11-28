//! Managed transfers against a socketpair peer with independently ordered frames and pipe EOF.
mod common;

use std::fs::File;
use std::future::Future;
use std::io::{Read, Write};
use std::os::fd::OwnedFd;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use amused_sdk::wire::{make_pipe, recv_frame, send_frame};
use amused_sdk::{
    Client, ClientConfig, Connection, Error, Role, TransferError, TransferOpenParams,
};
use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::io::AsyncReadExt;
use tokio::sync::mpsc;
use tokio::time::{timeout, Instant};

const LIMIT: Duration = Duration::from_secs(5);

fn run(test: impl Future<Output = ()>) {
    run_on(tokio::runtime::Builder::new_current_thread(), test);
}

fn run_on(mut runtime: tokio::runtime::Builder, test: impl Future<Output = ()>) {
    common::in_isolated_test(|| {
        let count = || std::fs::read_dir("/proc/self/fd").unwrap().count();
        let before = count();
        runtime
            .enable_all()
            .build()
            .unwrap()
            .block_on(async { timeout(LIMIT, test).await.expect("transfer case stalled") });
        assert_eq!(count(), before, "leaked descriptors");
    });
}

struct Peer(AsyncFd<UnixStream>);

impl Peer {
    async fn connect(config: ClientConfig) -> (Self, Connection) {
        let (server, local) = UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let peer = Self(AsyncFd::new(server).unwrap());
        let handshake = async {
            assert_eq!(peer.recv().await["method"], "hello");
            peer.send(json!({"jsonrpc":"2.0","id":"p1","result":{
                "version":1,"role":"client","grants":{"operations":["vm.download","vm.upload","chat.image","chat.voice","status.get"]}
            }})).await;
        };
        let (conn, ()) = tokio::join!(
            Connection::from_stream_with_config(local, Role::Client, None, config),
            handshake
        );
        (peer, conn.unwrap())
    }

    async fn recv(&self) -> Value {
        recv_frame(&self.0).await.unwrap().unwrap().value
    }

    async fn send(&self, value: Value) {
        send_frame(&self.0, &value, None, None).await.unwrap();
    }

    async fn opened(&self, id: &str, mode: &str, fd: OwnedFd) {
        send_frame(
            &self.0,
            &json!({"jsonrpc":"2.0","id":id,"result":{"transfer":id,"fd":mode}}),
            Some(fd),
            None,
        )
        .await
        .unwrap();
    }

    async fn download(&self, id: &str, data: &[u8]) {
        let (reader, writer) = make_pipe().unwrap();
        File::from(writer).write_all(data).unwrap();
        self.opened(id, "read", reader).await;
    }

    async fn ended(&self, id: &str, mut params: Value) {
        params["transfer"] = json!(id);
        self.send(json!({"jsonrpc":"2.0","method":"transfer.ended","params":params}))
            .await;
    }

    async fn rejected(&self, id: &str, kind: &str) {
        self.send(json!({"jsonrpc":"2.0","id":id,"error":{"code":-32010,"message":kind,"data":{"kind":kind}}})).await;
    }

    async fn cancel(&self, id: &str) {
        let note = self.recv().await;
        assert_eq!(note["method"], "transfer.cancel");
        assert_eq!(note["params"], json!({"transfer":id}));
    }

    async fn status(&self, client: &Client) {
        let reply = async {
            let req = self.recv().await;
            assert_eq!(req["method"], "status.get");
            self.send(json!({"jsonrpc":"2.0","id":req["id"],"result":{"ready":true}}))
                .await;
        };
        let (result, ()) = tokio::join!(client.status_get(), reply);
        assert_eq!(result.unwrap(), json!({"ready":true}));
    }
}

fn deadline() -> Instant {
    Instant::now() + LIMIT
}

fn get() -> TransferOpenParams {
    TransferOpenParams::vm_download("from", None)
}

fn put() -> TransferOpenParams {
    TransferOpenParams::vm_upload("to", None)
}

fn completed(bytes: u64, marker: &str) -> Value {
    json!({"status":"completed","bytes":bytes,"result":{"marker":marker}})
}

#[test]
fn reverse_opens_receipts_and_raw_notifications_share_one_reader() {
    run(async {
        let (raw, mut notes) = mpsc::channel(3);
        let (peer, conn) = Peer::connect(ClientConfig {
            notification_tx: Some(raw),
            ..Default::default()
        })
        .await;
        let client = conn.client();
        let mut a = client.begin_transfer(get(), deadline()).await.unwrap();
        let mut b = client.begin_transfer(get(), deadline()).await.unwrap();
        let raw = client.start_transfer_open(get()).await.unwrap();
        for id in [a.id(), b.id(), raw.id()] {
            assert_eq!(peer.recv().await["id"], id);
        }
        // Cancel only the wait. The same handle must still receive its terminal.
        tokio::select! {
            biased;
            _ = b.ended() => panic!("receipt before reply"),
            _ = std::future::ready(()) => (),
        }
        peer.download(raw.id(), b"r").await;
        peer.download(b.id(), b"bb").await;
        peer.download(a.id(), b"a").await;
        peer.ended(b.id(), completed(2, "B")).await;
        peer.ended(raw.id(), completed(1, "raw")).await;
        peer.ended(a.id(), completed(1, "A")).await;
        peer.send(json!({"jsonrpc":"2.0","method":"unrelated","params":{}}))
            .await;
        peer.status(&client).await;
        assert_eq!(client.pending_count(), 0);

        let raw_id = raw.id().to_owned();
        let opened_raw = raw.await.unwrap();
        let ra = a.ended().await.unwrap();
        let rb = b.ended().await.unwrap();
        assert_eq!((ra.bytes, ra.result), (1, json!({"marker":"A"})));
        assert_eq!((rb.bytes, rb.result), (2, json!({"marker":"B"})));
        for (pipe, expected) in [
            (b.open().await.unwrap(), "bb"),
            (a.open().await.unwrap(), "a"),
            (opened_raw, "r"),
        ] {
            let mut data = String::new();
            File::from(pipe.fd).read_to_string(&mut data).unwrap();
            assert_eq!(data, expected);
        }
        assert_eq!(notes.recv().await.unwrap().params["transfer"], raw_id);
        assert_eq!(notes.recv().await.unwrap().method, "unrelated");
        assert!(notes.try_recv().is_err());
        assert!(!client.notifications_interrupted());
        conn.close().await;
    });
}

#[test]
fn pending_cancel_drains_rejection_or_crossed_success() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let mut rejected = client.begin_transfer(put(), deadline()).await.unwrap();
        let mut crossed = client.begin_transfer(put(), deadline()).await.unwrap();
        for id in [rejected.id(), crossed.id()] {
            assert_eq!(peer.recv().await["id"], id);
        }
        for transfer in [&mut rejected, &mut crossed] {
            transfer.cancel().await.unwrap();
            transfer.cancel().await.unwrap();
            peer.cancel(transfer.id()).await;
        }
        peer.rejected(rejected.id(), "cancelled").await;
        let (reader, writer) = make_pipe().unwrap();
        peer.opened(crossed.id(), "write", writer).await;
        peer.ended(crossed.id(), completed(0, "committed")).await;
        peer.status(&client).await;
        assert_eq!(
            amused_sdk::PipeReader::from_owned_fd(reader)
                .unwrap()
                .read(&mut [0])
                .await
                .unwrap(),
            0,
            "late pipe stayed open"
        );
        assert!(matches!(
            rejected.open().await,
            Err(TransferError::Cancelled(_))
        ));
        assert!(matches!(
            rejected.ended().await,
            Err(TransferError::Cancelled(_))
        ));
        assert!(matches!(
            crossed.ended().await,
            Err(TransferError::OutcomeUnknown(_))
        ));

        // Cancellation after a real source confirmation can cross a genuine success.
        let mut confirmed = client.begin_transfer(put(), deadline()).await.unwrap();
        assert_eq!(peer.recv().await["id"], confirmed.id());
        let (_reader, writer) = make_pipe().unwrap();
        peer.opened(confirmed.id(), "write", writer).await;
        drop(confirmed.open().await.unwrap());
        confirmed.source_done(0).await.unwrap();
        assert_eq!(peer.recv().await["method"], "transfer.source_done");
        confirmed.cancel().await.unwrap();
        peer.cancel(confirmed.id()).await;
        peer.ended(confirmed.id(), completed(0, "committed")).await;
        assert_eq!(
            confirmed.ended().await.unwrap().result,
            json!({"marker":"committed"})
        );
        assert_eq!(client.pending_count(), 0);
        conn.close().await;
    });
}

#[test]
fn terminal_decisions_survive_eof_and_missing_mutation_receipt_is_unknown() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let mut success = client.begin_transfer(put(), deadline()).await.unwrap();
        let mut lost = client.begin_transfer(put(), deadline()).await.unwrap();
        let mut read = client.begin_transfer(get(), deadline()).await.unwrap();
        let mut denied = client.begin_transfer(put(), deadline()).await.unwrap();
        for id in [success.id(), lost.id(), read.id(), denied.id()] {
            assert_eq!(peer.recv().await["id"], id);
        }
        let (sink, fd) = make_pipe().unwrap();
        peer.opened(success.id(), "write", fd).await;
        let mut output = File::from(success.open().await.unwrap().fd);
        output.write_all(b"x").unwrap();
        drop(output);
        success.source_done(1).await.unwrap();
        success.source_done(1).await.unwrap();
        assert!(matches!(
            success.source_done(2).await,
            Err(TransferError::Local(_))
        ));
        let note = peer.recv().await;
        assert_eq!(note["method"], "transfer.source_done");
        assert_eq!(note["params"], json!({"transfer":success.id(),"bytes":1}));
        let mut actual = vec![];
        File::from(sink).read_to_end(&mut actual).unwrap();
        assert_eq!(actual, b"x");

        let (_reader, fd) = make_pipe().unwrap();
        peer.opened(lost.id(), "write", fd).await;
        File::from(lost.open().await.unwrap().fd)
            .write_all(b"x")
            .unwrap();
        lost.source_done(1).await.unwrap();
        assert_eq!(peer.recv().await["params"]["transfer"], lost.id());
        peer.rejected(denied.id(), "invalid_target").await;
        peer.ended(success.id(), completed(1, "ok")).await;
        drop(peer);
        conn.wait_closed().await.unwrap();
        assert_eq!(success.ended().await.unwrap().bytes, 1);
        assert!(
            matches!(denied.open().await, Err(TransferError::Rejected(ref e)) if e.code == -32010)
        );
        assert!(matches!(
            denied.ended().await,
            Err(TransferError::Rejected(_))
        ));
        assert!(matches!(
            lost.ended().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert!(matches!(
            read.ended().await,
            Err(TransferError::Interrupted(Error::ConnectionClosed))
        ));
        assert_eq!(client.pending_count(), 0);
    });
}

#[test]
fn abandoned_slots_drain_late_pipes_and_reopen_at_full_capacity() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let mut ids = Vec::new();
        for index in 0..4 {
            let mut open = client.begin_transfer(put(), deadline()).await.unwrap();
            let id = open.id().to_owned();
            assert_eq!(peer.recv().await["id"], id);
            if index % 2 == 1 {
                let (_reader, fd) = make_pipe().unwrap();
                peer.opened(&id, "write", fd).await;
                drop(open.open().await.unwrap());
            }
            drop(open);
            peer.cancel(&id).await;
            ids.push(id);
        }
        assert!(matches!(
            client.begin_transfer(put(), deadline()).await,
            Err(TransferError::NotDispatched(Error::Capacity))
        ));
        let mut readers = Vec::new();
        for (index, id) in ids.iter().enumerate() {
            if index % 2 == 0 {
                let (reader, fd) = make_pipe().unwrap();
                peer.opened(id, "write", fd).await;
                readers.push(reader);
            }
            peer.ended(id, json!({"status":"cancelled","reason":"abandoned"}))
                .await;
        }
        peer.status(&client).await;
        for fd in readers {
            assert_eq!(
                amused_sdk::PipeReader::from_owned_fd(fd)
                    .unwrap()
                    .read(&mut [0])
                    .await
                    .unwrap(),
                0
            );
        }
        assert_eq!(client.pending_count(), 0);
        let mut handles = Vec::new();
        for _ in 0..4 {
            handles.push(client.begin_transfer(put(), deadline()).await.unwrap());
        }
        for mut handle in handles {
            assert_eq!(peer.recv().await["id"], handle.id());
            peer.rejected(handle.id(), "limit").await;
            assert!(matches!(
                handle.ended().await,
                Err(TransferError::Rejected(_))
            ));
        }
        assert_eq!(client.pending_count(), 0);
        conn.close().await;
    });
}

#[test]
fn deadlines_distinguish_local_non_dispatch_from_unconfirmed_open_or_terminal() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        assert!(matches!(
            client.begin_transfer(put(), Instant::now()).await,
            Err(TransferError::NotDispatched(Error::Timeout))
        ));
        assert!(matches!(
            client
                .begin_transfer(
                    TransferOpenParams::vm_upload("to", Some(1 << 53)),
                    deadline()
                )
                .await,
            Err(TransferError::NotDispatched(Error::Usage(_)))
        ));
        let mut write = client
            .begin_transfer(put(), Instant::now() + Duration::from_millis(80))
            .await
            .unwrap();
        assert_eq!(peer.recv().await["id"], "p2");
        assert!(matches!(
            write.open().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        peer.cancel(write.id()).await;
        peer.rejected(write.id(), "cancelled").await;
        let mut read = client
            .begin_transfer(get(), Instant::now() + Duration::from_millis(80))
            .await
            .unwrap();
        assert_eq!(peer.recv().await["id"], "p3");
        peer.download(read.id(), b"").await;
        drop(read.open().await.unwrap());
        assert!(matches!(
            read.ended().await,
            Err(TransferError::Interrupted(Error::Timeout))
        ));
        peer.cancel(read.id()).await;
        peer.ended(read.id(), json!({"status":"failed","reason":"deadline"}))
            .await;
        peer.status(&client).await;
        assert!(matches!(
            write.ended().await,
            Err(TransferError::Cancelled(_))
        ));
        assert!(
            matches!(read.ended().await, Err(TransferError::Failed(reason)) if reason=="deadline")
        );
        assert_eq!(client.pending_count(), 0);
        conn.close().await;
    });
}

#[test]
fn blocked_writer_bounds_admission_and_control_then_drains_one_cancel_per_open() {
    run(async {
        let (peer, conn) = Peer::connect(ClientConfig {
            write_queue_capacity: 1,
            ..Default::default()
        })
        .await;
        let client = conn.client();
        let end = Instant::now() + Duration::from_millis(650);
        let mut first = client
            .begin_transfer(
                TransferOpenParams::chat_image("side", "", "image/png", None),
                end,
            )
            .await
            .unwrap();
        let mut second = client.begin_transfer(put(), end).await.unwrap();
        for transfer in [&mut first, &mut second] {
            assert_eq!(peer.recv().await["id"], transfer.id());
            let (_reader, fd) = make_pipe().unwrap();
            peer.opened(transfer.id(), "write", fd).await;
            drop(transfer.open().await.unwrap());
        }
        // Stop reading and fill both the Unix socket and the one-frame queue.
        let payload = Value::String("x".repeat(900_000));
        let mut queued = 0;
        while let Ok(sent) = timeout(
            Duration::from_millis(40),
            client.notify("load", payload.clone()),
        )
        .await
        {
            sent.unwrap();
            queued += 1;
            assert!(queued <= 16, "writer never experienced backpressure");
        }
        assert!(matches!(
            client
                .begin_transfer(get(), Instant::now() + Duration::from_millis(35))
                .await,
            Err(TransferError::NotDispatched(Error::Timeout))
        ));
        let (source, cancel) = tokio::join!(first.source_done(0), second.cancel());
        assert!(matches!(
            source,
            Err(TransferError::Interrupted(Error::Timeout))
        ));
        assert!(matches!(cancel, Err(TransferError::OutcomeUnknown(_))));
        for _ in 0..queued {
            assert_eq!(peer.recv().await["method"], "load");
        }
        let mut ids = Vec::new();
        for _ in 0..2 {
            let note = peer.recv().await;
            assert_eq!(note["method"], "transfer.cancel");
            ids.push(note["params"]["transfer"].as_str().unwrap().to_owned());
        }
        ids.sort();
        assert_eq!(ids, [first.id(), second.id()]);
        for id in ids {
            peer.ended(
                &id,
                json!({"status":"outcome_unknown","reason":"unconfirmed"}),
            )
            .await;
        }
        peer.status(&client).await;
        assert!(
            matches!(first.ended().await, Err(TransferError::OutcomeUnknown(reason)) if reason=="unconfirmed")
        );
        assert!(
            matches!(second.ended().await, Err(TransferError::OutcomeUnknown(reason)) if reason=="unconfirmed")
        );
        assert_eq!(client.pending_count(), 0);
        conn.close().await;
    });
}

#[test]
fn malformed_receipts_are_scoped_to_their_managed_transfer() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        for bad in [
            json!({"status":"completed","bytes":1u64<<53,"result":{}}),
            json!({"status":"completed","bytes":0,"result":null}),
            json!({"status":"completed","bytes":-1,"result":{}}),
            json!({"status":"outcome_unknown"}),
            json!({"status":"other","reason":"unexpected"}),
        ] {
            let mut upload = client.begin_transfer(put(), deadline()).await.unwrap();
            assert_eq!(peer.recv().await["id"], upload.id());
            let (_reader, fd) = make_pipe().unwrap();
            peer.opened(upload.id(), "write", fd).await;
            peer.ended(upload.id(), bad).await;
            assert!(matches!(
                upload.ended().await,
                Err(TransferError::OutcomeUnknown(_))
            ));
            peer.status(&client).await;
        }
        assert_eq!(client.pending_count(), 0);
        conn.close().await;
    });
}

#[test]
fn late_open_preserves_failure_and_early_success_cannot_confirm_a_source() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let end = Instant::now() + Duration::from_millis(200);
        let mut late = client.begin_transfer(put(), end).await.unwrap();
        let mut early = client.begin_transfer(put(), deadline()).await.unwrap();
        let mut unclaimed = client.begin_transfer(put(), end).await.unwrap();
        for handle in [&late, &early, &unclaimed] {
            assert_eq!(peer.recv().await["id"], handle.id());
            let (_reader, fd) = make_pipe().unwrap();
            peer.opened(handle.id(), "write", fd).await;
        }
        drop(early.open().await.unwrap());
        peer.ended(
            late.id(),
            json!({"status":"failed","reason":"broker refused"}),
        )
        .await;
        peer.ended(early.id(), completed(1, "premature")).await;
        peer.ended(unclaimed.id(), completed(1, "premature")).await;
        peer.status(&client).await;
        assert!(matches!(
            unclaimed.source_done(1).await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert!(matches!(
            unclaimed.ended().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert!(matches!(
            early.ended().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert!(matches!(early.source_done(1).await,
            Err(TransferError::OutcomeUnknown(reason)) if reason.contains("before source_done")));
        tokio::time::sleep_until(end).await;
        assert!(matches!(
            unclaimed.open().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert!(
            matches!(late.open().await, Err(TransferError::Failed(reason)) if reason=="broker refused")
        );
        assert!(
            matches!(late.ended().await, Err(TransferError::Failed(reason)) if reason=="broker refused")
        );
        // No source_done or cancel may follow either terminal decision.
        peer.status(&client).await;
        conn.close().await;
    });
}

#[test]
fn unclaimed_pipes_close_on_failure_and_loss_but_confirmed_download_survives_eof() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let mut failed = client.begin_transfer(put(), deadline()).await.unwrap();
        let mut lost = client.begin_transfer(put(), deadline()).await.unwrap();
        let mut completed_read = client.begin_transfer(get(), deadline()).await.unwrap();
        for handle in [&failed, &lost, &completed_read] {
            assert_eq!(peer.recv().await["id"], handle.id());
        }
        let (failed_reader, fd) = make_pipe().unwrap();
        peer.opened(failed.id(), "write", fd).await;
        let (lost_reader, fd) = make_pipe().unwrap();
        peer.opened(lost.id(), "write", fd).await;
        peer.download(completed_read.id(), b"ok").await;
        peer.ended(completed_read.id(), completed(2, "ok")).await;
        peer.ended(failed.id(), json!({"status":"failed","reason":"refused"}))
            .await;
        peer.status(&client).await;
        let mut reader = amused_sdk::PipeReader::from_owned_fd(failed_reader).unwrap();
        assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
        assert!(matches!(failed.open().await, Err(TransferError::Failed(_))));

        drop(peer);
        conn.wait_closed().await.unwrap();
        let mut reader = amused_sdk::PipeReader::from_owned_fd(lost_reader).unwrap();
        assert_eq!(reader.read(&mut [0]).await.unwrap(), 0);
        assert!(matches!(
            lost.open().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        let mut bytes = Vec::new();
        completed_read
            .open()
            .await
            .unwrap()
            .into_pipe_reader()
            .unwrap()
            .read_to_end(&mut bytes)
            .await
            .unwrap();
        assert_eq!(bytes, b"ok");
        assert_eq!(completed_read.ended().await.unwrap().bytes, 2);
        assert_eq!(client.pending_count(), 0);
    });
}

#[test]
fn completed_slot_is_immediately_reusable_on_multithread_runtime() {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    runtime.worker_threads(2);
    run_on(runtime, async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let mut parked = Vec::new();
        for _ in 0..3 {
            let open = client.begin_transfer(get(), deadline()).await.unwrap();
            assert_eq!(peer.recv().await["id"], open.id());
            parked.push(open);
        }
        for _ in 0..128 {
            let mut handle = client.begin_transfer(get(), deadline()).await.unwrap();
            assert_eq!(peer.recv().await["id"], handle.id());
            peer.download(handle.id(), b"").await;
            drop(handle.open().await.unwrap());
            peer.ended(handle.id(), completed(0, "ready")).await;
            handle.ended().await.unwrap();
        }
        for handle in &mut parked {
            peer.rejected(handle.id(), "limit").await;
            assert!(matches!(
                handle.ended().await,
                Err(TransferError::Rejected(_))
            ));
        }
        assert_eq!(client.pending_count(), 0);
        conn.close().await;
    });
}

#[test]
fn missing_required_reply_invalidates_the_original_connection_after_cleanup_grace() {
    run(async {
        let config = ClientConfig {
            request_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        let (peer, conn) = Peer::connect(config).await;
        let client = conn.client();
        let end = Instant::now() + Duration::from_millis(180);
        let mut pending = client.begin_transfer(put(), end).await.unwrap();
        let mut accepted = client.begin_transfer(get(), end).await.unwrap();
        assert_eq!(peer.recv().await["id"], pending.id());
        assert_eq!(peer.recv().await["id"], accepted.id());
        peer.download(accepted.id(), b"").await;
        drop(accepted.open().await.unwrap());
        for handle in [&mut accepted, &mut pending] {
            handle.cancel().await.unwrap();
            peer.cancel(handle.id()).await;
        }
        peer.status(&client).await;
        assert!(matches!(conn.wait_closed().await, Err(Error::Timeout)));
        assert!(recv_frame(&peer.0).await.unwrap().is_none());
        assert!(matches!(
            accepted.ended().await,
            Err(TransferError::Interrupted(Error::Timeout))
        ));
        assert!(matches!(
            pending.ended().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert_eq!(client.pending_count(), 0);
        assert!(matches!(
            client.begin_transfer(get(), deadline()).await,
            Err(TransferError::NotDispatched(Error::Timeout))
        ));
    });
}

#[test]
fn post_deadline_cleanup_bounds_a_stuck_writer() {
    run(async {
        let config = ClientConfig {
            write_queue_capacity: 1,
            request_timeout: Duration::from_millis(200),
            write_timeout: LIMIT,
            ..Default::default()
        };
        let (peer, conn) = Peer::connect(config).await;
        let client = conn.client();
        let end = Instant::now() + Duration::from_millis(450);
        let mut handle = client.begin_transfer(put(), end).await.unwrap();
        assert_eq!(peer.recv().await["id"], handle.id());
        let payload = Value::String("x".repeat(900_000));
        let mut queued = 0;
        while let Ok(res) = timeout(
            Duration::from_millis(35),
            client.notify("load", payload.clone()),
        )
        .await
        {
            res.unwrap();
            queued += 1;
            assert!(queued <= 16);
        }
        // Neither the queue reservation for cancel nor a stalled write may mask
        // the missing open reply. Keep the peer and its socket buffer alive.
        tokio::time::sleep_until(end).await;
        assert!(matches!(
            handle.cancel().await,
            Err(TransferError::OutcomeUnknown(_))
        ));
        assert!(matches!(
            timeout(Duration::from_secs(2), conn.wait_closed())
                .await
                .unwrap(),
            Err(Error::Timeout)
        ));
        assert_eq!(client.pending_count(), 0);
        drop(peer);
    });
}

#[test]
fn buffered_media_loss_changes_only_when_source_done_enters_the_writer_queue() {
    run(async {
        let image = TransferOpenParams::chat_image("side", "caption", "image/png", None);
        let voice = TransferOpenParams::ChatVoice {
            destination: amused_sdk::MediaDestination::Main,
            text: None,
            device: None,
            output_modality: None,
            expected_bytes: None,
        };
        for params in [image, voice] {
            for confirmed in [false, true] {
                let (peer, conn) = Peer::connect(Default::default()).await;
                let client = conn.client();
                let mut handle = client
                    .begin_transfer(params.clone(), deadline())
                    .await
                    .unwrap();
                assert_eq!(peer.recv().await["id"], handle.id());
                let (_reader, fd) = make_pipe().unwrap();
                peer.opened(handle.id(), "write", fd).await;
                File::from(handle.open().await.unwrap().fd)
                    .write_all(b"prefix")
                    .unwrap();
                if confirmed {
                    handle.source_done(6).await.unwrap();
                    assert_eq!(peer.recv().await["method"], "transfer.source_done");
                }
                drop(peer);
                conn.wait_closed().await.unwrap();
                let err = handle.ended().await.unwrap_err();
                if confirmed {
                    assert!(matches!(err, TransferError::OutcomeUnknown(_)));
                } else {
                    assert!(matches!(
                        err,
                        TransferError::Interrupted(Error::ConnectionClosed)
                    ));
                }
            }
        }
    });
}

#[test]
fn direct_ended_rejects_count_mismatch_after_typed_or_raw_source_confirmation() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        for raw in [false, true] {
            let mut upload = client.begin_transfer(put(), deadline()).await.unwrap();
            assert_eq!(peer.recv().await["id"], upload.id());
            let (_reader, fd) = make_pipe().unwrap();
            peer.opened(upload.id(), "write", fd).await;
            File::from(upload.open().await.unwrap().fd)
                .write_all(b"abc")
                .unwrap();
            if raw {
                client
                    .notify(
                        "transfer.source_done",
                        json!({"transfer": upload.id(), "bytes":3}),
                    )
                    .await
                    .unwrap();
            } else {
                upload.source_done(3).await.unwrap();
            }
            assert_eq!(peer.recv().await["params"]["bytes"], 3);
            upload.source_done(3).await.unwrap();
            assert!(matches!(
                upload.source_done(2).await,
                Err(TransferError::Local(_))
            ));
            peer.ended(upload.id(), completed(999, "wrong")).await;
            assert!(
                matches!(upload.ended().await, Err(TransferError::OutcomeUnknown(reason)) if reason.contains("999") && reason.contains("3"))
            );
        }
        peer.status(&client).await;
        conn.close().await;
    });
}

#[test]
fn early_drop_starts_bounded_grace_with_hour_long_operation_deadlines() {
    run(async {
        let config = ClientConfig {
            request_timeout: Duration::from_millis(150),
            ..Default::default()
        };
        let (peer, conn) = Peer::connect(config).await;
        let client = conn.client();
        let end = Instant::now() + Duration::from_secs(3600);
        let mut ids = Vec::new();
        for _ in 0..4 {
            let h = client.begin_transfer(get(), end).await.unwrap();
            assert_eq!(peer.recv().await["id"], h.id());
            ids.push(h.id().to_owned());
            drop(h);
            peer.cancel(ids.last().unwrap()).await;
        }
        peer.status(&client).await;
        assert!(matches!(
            timeout(Duration::from_secs(1), conn.wait_closed())
                .await
                .unwrap(),
            Err(Error::Timeout)
        ));
        assert_eq!(client.pending_count(), 0);
        assert!(recv_frame(&peer.0).await.unwrap().is_none());
    });
}

#[test]
fn cancel_after_download_completion_closes_only_the_unclaimed_offer() {
    run(async {
        let (peer, conn) = Peer::connect(Default::default()).await;
        let client = conn.client();
        let count = || std::fs::read_dir("/proc/self/fd").unwrap().count();
        let baseline = count();
        for claim in [false, true] {
            let mut handle = client.begin_transfer(get(), deadline()).await.unwrap();
            assert_eq!(peer.recv().await["id"], handle.id());
            peer.download(handle.id(), b"x").await;
            let pipe = if claim {
                Some(handle.open().await.unwrap().fd)
            } else {
                None
            };
            peer.ended(handle.id(), completed(1, "ready")).await;
            let receipt = handle.ended().await.unwrap();
            handle.cancel().await.unwrap();
            assert_eq!(handle.ended().await.unwrap(), receipt);
            assert_eq!(count(), baseline + usize::from(claim));
            if let Some(pipe) = pipe {
                let mut bytes = Vec::new();
                File::from(pipe).read_to_end(&mut bytes).unwrap();
                assert_eq!(bytes, b"x");
            } else {
                assert!(matches!(
                    handle.open().await,
                    Err(TransferError::Local(Error::Usage(_)))
                ));
            }
        }
        peer.status(&client).await;
        conn.close().await;
    });
}

#[test]
fn concurrent_source_confirmations_admit_one_count_under_writer_backpressure() {
    use std::future::poll_fn;
    use std::task::Poll;

    run(async {
        let config = ClientConfig {
            write_queue_capacity: 1,
            ..Default::default()
        };
        let (peer, conn) = Peer::connect(config).await;
        let client = conn.client();
        for (raw_first, typed_count) in [(true, 2), (true, 3), (false, 3), (false, 2)] {
            let mut handle = client.begin_transfer(put(), deadline()).await.unwrap();
            let id = handle.id().to_owned();
            assert_eq!(peer.recv().await["id"], id);
            let (_reader, fd) = make_pipe().unwrap();
            peer.opened(&id, "write", fd).await;
            let winning_count = if raw_first { 3 } else { typed_count };
            File::from(handle.open().await.unwrap().fd)
                .write_all(&b"abc"[..winning_count as usize])
                .unwrap();
            let load = json!("x".repeat(900_000));
            client.notify("load", load.clone()).await.unwrap();
            client.notify("load", load).await.unwrap();
            let mut raw =
                Box::pin(client.notify("transfer.source_done", json!({"transfer":id,"bytes":3})));
            let mut typed = Box::pin(handle.source_done(typed_count));
            poll_fn(|cx| {
                if raw_first {
                    assert!(raw.as_mut().poll(cx).is_pending());
                    assert!(typed.as_mut().poll(cx).is_pending());
                } else {
                    assert!(typed.as_mut().poll(cx).is_pending());
                    assert!(raw.as_mut().poll(cx).is_pending());
                }
                Poll::Ready(())
            })
            .await;
            let drain = async {
                for _ in 0..2 {
                    assert_eq!(peer.recv().await["method"], "load");
                }
                let note = peer.recv().await;
                assert_eq!(note["method"], "transfer.source_done");
                assert_eq!(note["params"], json!({"transfer":id,"bytes":winning_count}));
            };
            let (raw, typed, ()) = tokio::join!(raw, typed, drain);
            if raw_first && typed_count != 3 {
                assert!(matches!(typed, Err(TransferError::Local(Error::Usage(_)))));
                raw.unwrap();
            } else if !raw_first && typed_count != 3 {
                assert!(matches!(raw, Err(Error::Usage(_))));
                typed.unwrap();
            } else {
                raw.unwrap();
                typed.unwrap();
            }
            // The next wire frame must be the status call.
            peer.status(&client).await;
            peer.ended(&id, completed(winning_count, "ok")).await;
            assert_eq!(handle.ended().await.unwrap().bytes, winning_count);
        }
        // Raw opens keep their existing notification behavior.
        let raw_open = client.start_transfer_open(put()).await.unwrap();
        let id = raw_open.id().to_owned();
        assert_eq!(peer.recv().await["id"], id);
        let (_reader, fd) = make_pipe().unwrap();
        peer.opened(&id, "write", fd).await;
        drop(raw_open.await.unwrap());
        for bytes in [3, 3, 2] {
            client
                .notify("transfer.source_done", json!({"transfer":id,"bytes":bytes}))
                .await
                .unwrap();
            assert_eq!(
                peer.recv().await["params"],
                json!({"transfer":id,"bytes":bytes})
            );
        }
        conn.close().await;
    });
}
