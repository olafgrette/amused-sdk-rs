mod common;

use std::collections::BTreeMap;
use std::io::{self, Write};
use std::mem::{size_of, zeroed};
use std::net::Shutdown;
use std::os::fd::{AsFd, AsRawFd, OwnedFd, RawFd};
use std::os::unix::net::{UnixListener, UnixStream};
use std::ptr;
use std::time::Duration;

use amused_sdk::wire::{
    self, encode_frame, is_cloexec, make_pipe, recv_frame, send_frame, PipeDirection,
};
use amused_sdk::{
    BoxFuture, Client, ClientConfig, CommandSpec, Connection, Error, InvokeRequest, ParamSpec,
    Provider, ProviderDescription, Role, RpcError, TransferOpenParams, WireError,
};
use serde_json::{json, Value};
use tempfile::tempdir;
use tokio::io::unix::AsyncFd;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn drain(mut pipe: amused_sdk::PipeReader) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    pipe.read_to_end(&mut out).await?;
    Ok(out)
}
use tokio::sync::mpsc;

fn run<F: std::future::Future<Output = ()>>(f: F) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f);
}

fn run_isolated_fd_check<F: std::future::Future<Output = ()>>(f: F) {
    common::in_isolated_test(|| {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let start_fds = count_open_fds();
        rt.block_on(f);
        assert_eq!(
            count_open_fds(),
            start_fds,
            "open FD count did not return to baseline"
        );
        drop(rt);
    });
}

fn count_open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd")
        .expect("read /proc/self/fd")
        .count()
}

fn nonblocking_pair() -> (AsyncFd<UnixStream>, AsyncFd<UnixStream>) {
    let (a, b) = UnixStream::pair().expect("UnixStream::pair");
    a.set_nonblocking(true).unwrap();
    b.set_nonblocking(true).unwrap();
    (AsyncFd::new(a).unwrap(), AsyncFd::new(b).unwrap())
}

fn send_raw_with_fds(sock_fd: RawFd, data: &[u8], fds: &[RawFd]) -> io::Result<usize> {
    let mut iov = libc::iovec {
        iov_base: data.as_ptr() as *mut libc::c_void,
        iov_len: data.len(),
    };
    let mut msg: libc::msghdr = unsafe { zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;

    let mut cmsg_storage = vec![0usize; 64];
    if !fds.is_empty() {
        let data_bytes = std::mem::size_of_val(fds);
        let space = unsafe { libc::CMSG_SPACE(data_bytes as u32) as usize };
        assert!(space <= cmsg_storage.len() * size_of::<usize>());
        msg.msg_control = cmsg_storage.as_mut_ptr().cast();
        msg.msg_controllen = space as _;
        unsafe {
            let cmsg = libc::CMSG_FIRSTHDR(&msg);
            assert!(!cmsg.is_null());
            (*cmsg).cmsg_level = libc::SOL_SOCKET;
            (*cmsg).cmsg_type = libc::SCM_RIGHTS;
            (*cmsg).cmsg_len = libc::CMSG_LEN(data_bytes as u32) as _;
            let dst = libc::CMSG_DATA(cmsg);
            for (i, &raw) in fds.iter().enumerate() {
                ptr::write_unaligned(dst.add(i * size_of::<RawFd>()).cast::<RawFd>(), raw);
            }
        }
    }

    let n = unsafe { libc::sendmsg(sock_fd, &msg, libc::MSG_NOSIGNAL) };
    if n < 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(n as usize)
    }
}

async fn send_fragmented(
    sock: &AsyncFd<UnixStream>,
    value: &Value,
    mut fd: Option<OwnedFd>,
    split_points: &[usize],
) {
    let bytes = encode_frame(value).expect("encode_frame");
    let mut pos = 0usize;

    if let Some(owned) = fd.take() {
        let _guard = sock.writable().await.unwrap();
        let n = send_raw_with_fds(sock.as_raw_fd(), &bytes[..1], &[owned.as_raw_fd()]).unwrap();
        assert_eq!(n, 1);
        drop(owned);
        pos = 1;
        tokio::task::yield_now().await;
    }

    for &end in split_points {
        if end > pos && end <= bytes.len() {
            let _guard = sock.writable().await.unwrap();
            let n = send_raw_with_fds(sock.as_raw_fd(), &bytes[pos..end], &[]).unwrap();
            assert_eq!(n, end - pos);
            pos = end;
            tokio::task::yield_now().await;
        }
    }
    while pos < bytes.len() {
        let _guard = sock.writable().await.unwrap();
        let n = send_raw_with_fds(sock.as_raw_fd(), &bytes[pos..], &[]).unwrap();
        assert!(n > 0);
        pos += n;
    }
}

fn hello_reply(role: Role) -> Value {
    json!({"jsonrpc": "2.0", "id": "p1", "result": {"version": 1, "role": role,
        "grants": {"operations": ["status.get", "vm.download"]}}})
}

#[test]
fn test_grants_require_an_explicit_list_of_operation_names() {
    use amused_sdk::HelloResult;

    for grants in [
        json!({}),
        json!(null),
        json!({"operations": "status.get"}),
        json!({"operations": [true]}),
        json!({"operations": [""]}),
        json!({"operations": [], "namespaces": null}),
        json!({"operations": [], "namespaces": [42]}),
    ] {
        let result = json!({"version": 1, "role": "client", "grants": grants});
        assert!(HelloResult::from_value(result).is_err());
    }
    let result = json!({"version": 1, "role": "client", "grants": {"operations": []}});
    let older = HelloResult::from_value(result).unwrap();
    assert!(older.operations.is_empty() && older.namespaces.is_empty());
    let result = json!({"version": 1, "role": "provider",
        "grants": {"operations": ["status.get"], "namespaces": ["p4"]}});
    assert!(HelloResult::from_value(result)
        .unwrap()
        .namespaces
        .contains("p4"));
}

struct TestEchoProvider;

impl Provider for TestEchoProvider {
    fn describe(&self, _client: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async move {
            let mut commands = BTreeMap::new();
            let mut spec = CommandSpec::new("Echo test");
            spec.required.insert(
                "marker".to_owned(),
                ParamSpec::new("string", "Nonempty marker echoed by test.echo"),
            );
            commands.insert("test.echo".to_owned(), spec);
            Ok(ProviderDescription { commands })
        })
    }

    fn invoke(&self, req: InvokeRequest, client: Client) -> BoxFuture<'_, Result<Value, RpcError>> {
        Box::pin(async move {
            assert_eq!(req.command, "test.echo");
            let marker = req
                .args
                .get("marker")
                .and_then(Value::as_str)
                .filter(|marker| !marker.is_empty())
                .expect("test.echo requires nonempty marker");
            assert_eq!(req.timeout_ms, Some(5000));
            let status = client
                .status_get()
                .await
                .map_err(|e| RpcError::new(-32000, e.to_string()))?;
            Ok(json!({
                "status": status,
                "args": req.args,
                "marker": marker,
                "timeout_ms": req.timeout_ms,
            }))
        })
    }
}

#[test]
fn test_plain_frame_and_fragmented_reads() {
    run(async {
        let (a, b) = nonblocking_pair();

        let payload = json!({
            "jsonrpc": "2.0",
            "id": "p1",
            "method": "hello",
            "params": { "version": 1, "role": "provider" }
        });

        let sender = tokio::spawn({
            let payload = payload.clone();
            async move {
                // Fragment header byte-by-byte and payload into small pieces.
                send_fragmented(&a, &payload, None, &[1, 2, 3, 4, 7, 15, 30]).await;
                drop(a);
            }
        });

        let frame = recv_frame(&b).await.unwrap().expect("expected frame");
        assert_eq!(frame.value, payload);
        assert!(frame.fd.is_none());
        assert!(recv_frame(&b).await.unwrap().is_none());
        sender.await.unwrap();
    });
}

#[test]
fn test_rpc_describe_and_nested_status_get_over_unix_socket() {
    run_isolated_fd_check(async {
        let dir = tempdir().unwrap();
        let sock_path = dir.path().join("broker.sock");
        let listener = UnixListener::bind(&sock_path).unwrap();
        listener.set_nonblocking(true).unwrap();
        let async_listener = AsyncFd::new(listener).unwrap();

        let broker = tokio::spawn(async move {
            let stream = loop {
                let mut guard = async_listener.readable().await.unwrap();
                match async_listener.get_ref().accept() {
                    Ok((s, _)) => break s,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        guard.clear_ready();
                        continue;
                    }
                    Err(e) => panic!("accept failed: {e}"),
                }
            };
            stream.set_nonblocking(true).unwrap();
            let sock = AsyncFd::new(stream).unwrap();

            // 1. Expect hello p1
            let f1 = recv_frame(&sock).await.unwrap().unwrap();
            assert!(f1.fd.is_none());
            assert_eq!(f1.value["id"], "p1");
            assert_eq!(f1.value["method"], "hello");
            assert_eq!(f1.value["params"]["version"], 1);
            assert_eq!(f1.value["params"]["role"], "provider");

            send_frame(
                &sock,
                &json!({
                    "jsonrpc": "2.0",
                    "id": "p1",
                    "result": { "version": 1, "role": "provider", "grants": { "operations": ["status.get"] } }
                }),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            // 2. Ask provider.describe c1
            send_frame(
                &sock,
                &json!({ "jsonrpc": "2.0", "id": "c1", "method": "provider.describe", "params": {} }),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            let desc = recv_frame(&sock).await.unwrap().unwrap();
            assert_eq!(desc.value["id"], "c1");
            assert_eq!(
                desc.value["result"],
                json!({"commands": {"test.echo": {
                    "description": "Echo test",
                    "required": {"marker": {"type": "string", "description": "Nonempty marker echoed by test.echo"}},
                    "optional": {}
                }}})
            );

            // 3. Call provider.invoke c2; provider must issue nested status.get p2 before answering c2.
            send_frame(
                &sock,
                &json!({
                    "jsonrpc": "2.0",
                    "id": "c2",
                    "method": "provider.invoke",
                    "params": {
                        "command": "test.echo",
                        "args": {"marker": "rust-marker"},
                        "timeout_ms": 5000
                    }
                }),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            let nested = recv_frame(&sock).await.unwrap().unwrap();
            assert!(nested.fd.is_none());
            assert_eq!(nested.value["id"], "p2");
            assert_eq!(nested.value["method"], "status.get");
            assert_eq!(nested.value["params"], json!({}));

            send_frame(
                &sock,
                &json!({
                    "jsonrpc": "2.0",
                    "id": "p2",
                    "result": { "paired": false, "state": "unpaired" }
                }),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            let invoke_reply = recv_frame(&sock).await.unwrap().unwrap();
            assert_eq!(invoke_reply.value["id"], "c2");
            assert_eq!(
                invoke_reply.value["result"],
                json!({
                    "status": { "paired": false, "state": "unpaired" },
                    "args": {"marker": "rust-marker"},
                    "marker": "rust-marker",
                    "timeout_ms": 5000
                })
            );

            // Legacy invoke shape is rejected without closing the connection.
            send_frame(
                &sock,
                &json!({
                    "jsonrpc": "2.0",
                    "id": "c3",
                    "method": "provider.invoke",
                    "params": {"command": "test.echo", "params": {}, "remaining_ms": 5000}
                }),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
            let legacy_reply = recv_frame(&sock).await.unwrap().unwrap();
            assert_eq!(legacy_reply.value["id"], "c3");
            assert_eq!(legacy_reply.value["error"]["code"], -32602);
            assert_eq!(
                legacy_reply.value["error"]["message"],
                "provider.invoke requires object 'args'"
            );

            // Clean close.
            let _ = sock.get_ref().shutdown(Shutdown::Both);
        });

        let conn = Connection::connect_provider(&sock_path, TestEchoProvider)
            .await
            .unwrap();
        assert_eq!(conn.hello_result().version, 1);
        assert_eq!(conn.hello_result().role, Some(Role::Provider));
        conn.wait_closed().await.unwrap();
        broker.await.unwrap();
    });
}

#[test]
fn test_reverse_order_fds_notifications_fragmented_large_and_empty() {
    run_isolated_fd_check(async {
        let (server_sock, client_stream) = UnixStream::pair().unwrap();
        server_sock.set_nonblocking(true).unwrap();
        let server_sock = AsyncFd::new(server_sock).unwrap();

        let large_payload: Vec<u8> = (0..(128 * 1024 + 37)).map(|i| (i % 251) as u8).collect();
        let expected_large = large_payload.clone();

        let broker = tokio::spawn(async move {
            // hello p1
            let hello = recv_frame(&server_sock).await.unwrap().unwrap();
            assert_eq!(hello.value["id"], "p1");
            send_frame(
                &server_sock,
                &hello_reply(Role::Provider),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            // Receive p2 ("two") and p3 ("three")
            let req2 = recv_frame(&server_sock).await.unwrap().unwrap();
            let req3 = recv_frame(&server_sock).await.unwrap().unwrap();
            assert_eq!(req2.value["id"], "p2");
            assert_eq!(req2.value["params"]["source"]["vm_path"], "two");
            assert_eq!(req3.value["id"], "p3");
            assert_eq!(req3.value["params"]["source"]["vm_path"], "three");

            let (r2, w2) = make_pipe().unwrap();
            let (r3, w3) = make_pipe().unwrap();

            // Interleave an unrelated notification before replies.
            send_frame(
                &server_sock,
                &json!({"jsonrpc": "2.0", "method": "notice.ping", "params": {"n": 1}}),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            // Reply p3 FIRST (reverse order) with fragmented header & payload!
            send_fragmented(
                &server_sock,
                &json!({"jsonrpc": "2.0", "id": "p3", "result": {"transfer": "p3", "fd": "read"}}),
                Some(r3),
                &[1, 2, 3, 4, 12, 24],
            )
            .await;

            // Write "three" and close writer 3, and send transfer.ended notification before p2 reply.
            let mut f3 = std::fs::File::from(w3);
            f3.write_all(b"three").unwrap();
            drop(f3);

            send_frame(
                &server_sock,
                &json!({
                    "jsonrpc": "2.0",
                    "method": "transfer.ended",
                    "params": {"transfer": "p3", "status": "completed", "bytes": 5, "result": {}}
                }),
                None,
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            // Reply p2 SECOND (fragmented).
            send_fragmented(
                &server_sock,
                &json!({"jsonrpc": "2.0", "id": "p2", "result": {"transfer": "p2", "fd": "read"}}),
                Some(r2),
                &[1, 2, 4, 10],
            )
            .await;

            let mut f2 = std::fs::File::from(w2);
            f2.write_all(b"two").unwrap();
            drop(f2);

            // Next: p4 (empty file) and p5 (> pipe capacity binary file) in reverse order.
            let req4 = recv_frame(&server_sock).await.unwrap().unwrap();
            let req5 = recv_frame(&server_sock).await.unwrap().unwrap();
            assert_eq!(req4.value["id"], "p4");
            assert_eq!(req5.value["id"], "p5");

            let (r4, w4) = make_pipe().unwrap();
            let (r5, w5) = make_pipe().unwrap();

            send_frame(
                &server_sock,
                &json!({"jsonrpc": "2.0", "id": "p5", "result": {"transfer": "p5", "fd": "read"}}),
                Some(r5),
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();
            send_frame(
                &server_sock,
                &json!({"jsonrpc": "2.0", "id": "p4", "result": {"transfer": "p4", "fd": "read"}}),
                Some(r4),
                Some(Duration::from_secs(5)),
            )
            .await
            .unwrap();

            // Empty pipe: close writer immediately.
            drop(w4);

            // Large binary payload (> 64 KiB pipe buffer): stream concurrently.
            let mut pw5 = amused_sdk::PipeWriter::from_owned_fd(w5).unwrap();
            pw5.write_all(&large_payload).await.unwrap();
            drop(pw5);
        });

        let (notif_tx, mut notif_rx) = mpsc::channel(16);
        let config = ClientConfig {
            notification_tx: Some(notif_tx),
            ..ClientConfig::default()
        };
        let conn = Connection::from_stream_with_config(client_stream, Role::Provider, None, config)
            .await
            .unwrap();
        let client = conn.client();

        let open2 = client
            .start_transfer_open(TransferOpenParams::vm_download("two", None))
            .await
            .unwrap();
        let open3 = client
            .start_transfer_open(TransferOpenParams::vm_download("three", None))
            .await
            .unwrap();
        assert_eq!(open2.id(), "p2");
        assert_eq!(open3.id(), "p3");

        let (b2, b3) = tokio::try_join!(
            async {
                let t = open2.await.unwrap();
                assert!(is_cloexec(t.fd.as_fd()).unwrap());
                drain(t.into_pipe_reader().unwrap()).await
            },
            async {
                let t = open3.await.unwrap();
                assert!(is_cloexec(t.fd.as_fd()).unwrap());
                drain(t.into_pipe_reader().unwrap()).await
            },
        )
        .unwrap();
        assert_eq!(b2, b"two");
        assert_eq!(b3, b"three");

        // Verify both notifications arrived and were non-blocking.
        let n1 = notif_rx.recv().await.unwrap();
        let n2 = notif_rx.recv().await.unwrap();
        assert_eq!(n1.method, "notice.ping");
        assert_eq!(n2.method, "transfer.ended");

        // Empty + large (> pipe buffer) reverse-order transfers.
        let open4 = client
            .start_transfer_open(TransferOpenParams::vm_download("empty", Some(0)))
            .await
            .unwrap();
        let open5 = client
            .start_transfer_open(TransferOpenParams::vm_download(
                "large.bin",
                Some(expected_large.len() as u64),
            ))
            .await
            .unwrap();
        let (b4, b5) = tokio::try_join!(
            async { drain(open4.await.unwrap().into_pipe_reader().unwrap()).await },
            async { drain(open5.await.unwrap().into_pipe_reader().unwrap()).await },
        )
        .unwrap();
        assert!(b4.is_empty());
        assert_eq!(b5, expected_large);

        conn.close().await;
        broker.await.unwrap();
    });
}

#[test]
fn test_malformed_fd_cases_reject_and_release_all_fds() {
    run_isolated_fd_check(async {
        let start_fds = count_open_fds();

        // 1. Extra FD (2 FDs on byte 0)
        {
            let (a, b) = nonblocking_pair();
            let bytes = encode_frame(
                &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
            )
            .unwrap();
            let (r1, _w1) = make_pipe().unwrap();
            let (r2, _w2) = make_pipe().unwrap();
            send_raw_with_fds(
                a.as_raw_fd(),
                &bytes[..1],
                &[r1.as_raw_fd(), r2.as_raw_fd()],
            )
            .unwrap();
            drop(r1);
            drop(r2);
            send_raw_with_fds(a.as_raw_fd(), &bytes[1..], &[]).unwrap();

            let err = recv_frame(&b).await.unwrap_err();
            assert!(
                matches!(err, WireError::ExtraFds { count: 2 }),
                "got {err:?}"
            );
        }
        assert_eq!(count_open_fds(), start_fds);

        // 2. Misplaced FD on header byte 1
        {
            let (a, b) = nonblocking_pair();
            let bytes = encode_frame(
                &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
            )
            .unwrap();
            let (r1, _w1) = make_pipe().unwrap();
            send_raw_with_fds(a.as_raw_fd(), &bytes[..1], &[]).unwrap();
            send_raw_with_fds(a.as_raw_fd(), &bytes[1..2], &[r1.as_raw_fd()]).unwrap();
            drop(r1);
            send_raw_with_fds(a.as_raw_fd(), &bytes[2..], &[]).unwrap();

            let err = recv_frame(&b).await.unwrap_err();
            assert!(
                matches!(err, WireError::MisplacedFd { count: 1 }),
                "got {err:?}"
            );
        }
        assert_eq!(count_open_fds(), start_fds);

        // 3. Misplaced FD on payload byte 0
        {
            let (a, b) = nonblocking_pair();
            let bytes = encode_frame(
                &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
            )
            .unwrap();
            let (r1, _w1) = make_pipe().unwrap();
            send_raw_with_fds(a.as_raw_fd(), &bytes[..4], &[]).unwrap();
            send_raw_with_fds(a.as_raw_fd(), &bytes[4..5], &[r1.as_raw_fd()]).unwrap();
            drop(r1);
            send_raw_with_fds(a.as_raw_fd(), &bytes[5..], &[]).unwrap();

            let err = recv_frame(&b).await.unwrap_err();
            assert!(
                matches!(err, WireError::MisplacedFd { count: 1 }),
                "got {err:?}"
            );
        }
        assert_eq!(count_open_fds(), start_fds);

        // 4. Truncated ancillary data (MSG_CTRUNC): send 20 FDs (> RECV_CMSG_MAX_FDS=16)
        {
            let (a, b) = nonblocking_pair();
            let bytes = encode_frame(
                &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
            )
            .unwrap();
            let mut pipes = Vec::new();
            let mut raw_fds = Vec::new();
            for _ in 0..20 {
                let (r, w) = make_pipe().unwrap();
                raw_fds.push(r.as_raw_fd());
                pipes.push((r, w));
            }
            send_raw_with_fds(a.as_raw_fd(), &bytes[..1], &raw_fds).unwrap();
            drop(pipes);
            send_raw_with_fds(a.as_raw_fd(), &bytes[1..], &[]).unwrap();

            let err = recv_frame(&b).await.unwrap_err();
            assert!(matches!(err, WireError::AncillaryTruncated), "got {err:?}");
        }
        assert_eq!(count_open_fds(), start_fds);

        // 5. EOF after byte 0 while holding an FD: must close held FD and return UnexpectedEof.
        {
            let (a, b) = nonblocking_pair();
            let bytes = encode_frame(
                &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
            )
            .unwrap();
            let (r1, _w1) = make_pipe().unwrap();
            send_raw_with_fds(a.as_raw_fd(), &bytes[..1], &[r1.as_raw_fd()]).unwrap();
            drop(r1);
            drop(a); // EOF after byte 0

            let err = recv_frame(&b).await.unwrap_err();
            assert!(matches!(err, WireError::UnexpectedEof), "got {err:?}");
        }
        assert_eq!(count_open_fds(), start_fds);

        // 6. Missing FD on transfer.open success response
        {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                // Send success response with NO FD!
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                    None,
                    None,
                )
                .await
                .unwrap();
            });

            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Provider,
                None,
                ClientConfig::default(),
            )
            .await
            .unwrap();
            let err = conn
                .client()
                .open_transfer(TransferOpenParams::vm_download("two", None))
                .await
                .unwrap_err();
            assert!(
                matches!(err, Error::Wire(WireError::MissingFd { ref transfer }) if transfer == "p2"),
                "got {err:?}"
            );
            conn.close().await;
            broker.await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);

        // 7. Wrong pipe access mode (write end sent for vm.download read), non-pipe FD,
        //    O_PATH FIFO FD, and FD on error/notification responses
        for case in [
            "wrong_dir",
            "non_pipe",
            "opath_fifo",
            "fd_on_error",
            "fd_on_notification",
        ] {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                match case {
                    "wrong_dir" => {
                        let (_r, w) = make_pipe().unwrap();
                        send_frame(
                        &server_sock,
                        &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                        Some(w),
                        None,
                    )
                    .await
                    .unwrap();
                    }
                    "non_pipe" => {
                        let (u1, _u2) = UnixStream::pair().unwrap();
                        send_frame(
                        &server_sock,
                        &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                        Some(u1.into()),
                        None,
                    )
                    .await
                    .unwrap();
                    }
                    "opath_fifo" => {
                        let (_dir, opath_fd) = make_opath_fifo();
                        send_frame(
                        &server_sock,
                        &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                        Some(opath_fd),
                        None,
                    )
                    .await
                    .unwrap();
                    }
                    "fd_on_error" => {
                        let (r, _w) = make_pipe().unwrap();
                        send_frame(
                        &server_sock,
                        &json!({"jsonrpc":"2.0","id":"p2","error":{"code":-32010,"message":"denied"}}),
                        Some(r),
                        None,
                    )
                    .await
                    .unwrap();
                    }
                    "fd_on_notification" => {
                        let (r, _w) = make_pipe().unwrap();
                        send_frame(
                        &server_sock,
                        &json!({"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p2","status":"failed"}}),
                        Some(r),
                        None,
                    )
                    .await
                    .unwrap();
                    }
                    _ => unreachable!(),
                }
            });

            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Provider,
                None,
                ClientConfig::default(),
            )
            .await
            .unwrap();
            let err = conn
                .client()
                .open_transfer(TransferOpenParams::vm_download("two", None))
                .await
                .unwrap_err();
            match case {
                "wrong_dir" => assert!(
                    matches!(
                        err,
                        Error::Wire(WireError::InvalidFdDirection {
                            expected: PipeDirection::Read,
                            ..
                        })
                    ),
                    "case {case}: got {err:?}"
                ),
                "non_pipe" | "opath_fifo" => assert!(
                    matches!(err, Error::Wire(WireError::InvalidFdType)),
                    "case {case}: got {err:?}"
                ),
                "fd_on_error" | "fd_on_notification" => assert!(
                    matches!(err, Error::Wire(WireError::UnexpectedFd)),
                    "case {case}: got {err:?}"
                ),
                _ => unreachable!(),
            }
            conn.close().await;
            broker.await.unwrap();
            assert_eq!(count_open_fds(), start_fds, "FD leak in case {case}");
        }
    });
}

#[test]
fn test_hello_version_rejection_and_abandoned_transfer_cleanup() {
    run_isolated_fd_check(async {
        let start_fds = count_open_fds();

        // 1. Hello RPC error rejection (-32002)
        {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(
                &server_sock,
                &json!({"jsonrpc":"2.0","id":"p1","error":{"code":-32002,"message":"unsupported version"}}),
                None,
                None,
            )
            .await
            .unwrap();
            });

            let err = Connection::from_stream_with_config(
                client_stream,
                Role::Client,
                None,
                ClientConfig::default(),
            )
            .await
            .err()
            .expect("expected hello rejection");
            assert!(matches!(err, Error::Rpc(RpcError { code: -32002, .. })));
            broker.await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);

        // 2. Abandoned transfer.open: late reply FD is drained and closed without leaking.
        {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Client), None, None)
                    .await
                    .unwrap();

                let open_req = recv_frame(&server_sock).await.unwrap().unwrap();
                assert_eq!(open_req.value["id"], "p2");
                let status_req = recv_frame(&server_sock).await.unwrap().unwrap();
                assert_eq!(status_req.value["id"], "p3");

                let (r2, w2) = make_pipe().unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                    Some(r2),
                    None,
                )
                .await
                .unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p3","result":{"ok":true}}),
                    None,
                    None,
                )
                .await
                .unwrap();

                // Wait briefly for client to process p2 and drop its read end -> w2 write fails with EPIPE.
                drop(w2);
            });

            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Client,
                None,
                ClientConfig::default(),
            )
            .await
            .unwrap();
            let client = conn.client();
            let open2 = client
                .start_transfer_open(TransferOpenParams::vm_download("abandoned", None))
                .await
                .unwrap();
            drop(open2); // abandon waiter before reply arrives

            let status = client.status_get().await.unwrap();
            assert_eq!(status, json!({"ok": true}));
            conn.close().await;
            broker.await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);
    });
}

#[test]
fn test_repeated_exchanges_preserve_fd_count() {
    run_isolated_fd_check(async {
        for round in 0..20 {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();

                let req2 = recv_frame(&server_sock).await.unwrap().unwrap();
                let req3 = recv_frame(&server_sock).await.unwrap().unwrap();
                assert_eq!(req2.value["id"], "p2");
                assert_eq!(req3.value["id"], "p3");

                let (r2, w2) = make_pipe().unwrap();
                let (r3, w3) = make_pipe().unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p3","result":{"transfer":"p3","fd":"read"}}),
                    Some(r3),
                    None,
                )
                .await
                .unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                    Some(r2),
                    None,
                )
                .await
                .unwrap();
                std::fs::File::from(w3).write_all(b"three").unwrap();
                std::fs::File::from(w2).write_all(b"two").unwrap();
            });

            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Provider,
                None,
                ClientConfig::default(),
            )
            .await
            .unwrap();
            let client = conn.client();
            let o2 = client
                .start_transfer_open(TransferOpenParams::vm_download("two", None))
                .await
                .unwrap();
            let o3 = client
                .start_transfer_open(TransferOpenParams::vm_download("three", None))
                .await
                .unwrap();
            let (b2, b3) = tokio::try_join!(
                async { drain(o2.await.unwrap().into_pipe_reader().unwrap()).await },
                async { drain(o3.await.unwrap().into_pipe_reader().unwrap()).await },
            )
            .unwrap();
            assert_eq!(b2, b"two", "round {round}");
            assert_eq!(b3, b"three", "round {round}");
            conn.close().await;
            broker.await.unwrap();
        }
    });
}

fn make_opath_fifo() -> (tempfile::TempDir, OwnedFd) {
    use std::ffi::CString;
    use std::os::fd::FromRawFd;
    use std::os::unix::ffi::OsStrExt;

    let dir = tempdir().unwrap();
    let path = dir.path().join("opath.fifo");
    let cpath = CString::new(path.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(cpath.as_ptr(), 0o600) }, 0);
    let raw = unsafe { libc::open(cpath.as_ptr(), libc::O_PATH | libc::O_CLOEXEC) };
    assert!(
        raw >= 0,
        "open O_PATH fifo failed: {}",
        io::Error::last_os_error()
    );
    (dir, unsafe { OwnedFd::from_raw_fd(raw) })
}

#[test]
fn test_validate_pipe_fd_helpers() {
    run(async {
        let (r, w) = make_pipe().unwrap();
        assert!(is_cloexec(r.as_fd()).unwrap());
        assert!(is_cloexec(w.as_fd()).unwrap());
        wire::validate_pipe_fd(r.as_fd(), PipeDirection::Read).unwrap();
        wire::validate_pipe_fd(w.as_fd(), PipeDirection::Write).unwrap();
        assert!(matches!(
            wire::validate_pipe_fd(r.as_fd(), PipeDirection::Write),
            Err(WireError::InvalidFdDirection { .. })
        ));
        assert!(matches!(
            wire::validate_pipe_fd(w.as_fd(), PipeDirection::Read),
            Err(WireError::InvalidFdDirection { .. })
        ));
        let (_dir, opath) = make_opath_fifo();
        assert!(matches!(
            wire::validate_pipe_fd(opath.as_fd(), PipeDirection::Read),
            Err(WireError::InvalidFdType)
        ));
        assert!(matches!(
            wire::validate_pipe_fd(opath.as_fd(), PipeDirection::Write),
            Err(WireError::InvalidFdType)
        ));
    });
}

#[test]
fn test_frame_bounds_malformed_json_and_id_rules() {
    run_isolated_fd_check(async {
        let start_fds = count_open_fds();

        // 1. Length 0 with an FD on byte 0 -> InvalidFrameLength(0), FD closed.
        {
            let (a, b) = nonblocking_pair();
            let (r, _w) = make_pipe().unwrap();
            let header = 0u32.to_be_bytes();
            send_raw_with_fds(a.as_raw_fd(), &header[..1], &[r.as_raw_fd()]).unwrap();
            drop(r);
            send_raw_with_fds(a.as_raw_fd(), &header[1..], &[]).unwrap();
            let err = recv_frame(&b).await.unwrap_err();
            assert!(
                matches!(err, WireError::InvalidFrameLength(0)),
                "got {err:?}"
            );
        }
        assert_eq!(count_open_fds(), start_fds);

        // 2. Length > MAX_FRAME_LEN with an FD on byte 0 -> InvalidFrameLength, FD closed.
        {
            let (a, b) = nonblocking_pair();
            let (r, _w) = make_pipe().unwrap();
            let header = ((amused_sdk::MAX_FRAME_LEN + 1) as u32).to_be_bytes();
            send_raw_with_fds(a.as_raw_fd(), &header[..1], &[r.as_raw_fd()]).unwrap();
            drop(r);
            send_raw_with_fds(a.as_raw_fd(), &header[1..], &[]).unwrap();
            let err = recv_frame(&b).await.unwrap_err();
            assert!(
                matches!(err, WireError::InvalidFrameLength(_)),
                "got {err:?}"
            );
        }
        assert_eq!(count_open_fds(), start_fds);

        // 3. Non-object JSON with FD on byte 0 -> NotJsonObject, FD closed.
        {
            let (a, b) = nonblocking_pair();
            let (r, _w) = make_pipe().unwrap();
            let payload = b"[1,2,3]";
            let mut raw = Vec::new();
            raw.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            raw.extend_from_slice(payload);
            send_raw_with_fds(a.as_raw_fd(), &raw[..1], &[r.as_raw_fd()]).unwrap();
            drop(r);
            send_raw_with_fds(a.as_raw_fd(), &raw[1..], &[]).unwrap();
            let err = recv_frame(&b).await.unwrap_err();
            assert!(matches!(err, WireError::NotJsonObject), "got {err:?}");
        }
        assert_eq!(count_open_fds(), start_fds);

        // 4. Invalid UTF-8 payload with FD on byte 0 -> InvalidJson, FD closed.
        {
            let (a, b) = nonblocking_pair();
            let (r, _w) = make_pipe().unwrap();
            let payload = &[0xffu8, 0xfe, 0xfd];
            let mut raw = Vec::new();
            raw.extend_from_slice(&(payload.len() as u32).to_be_bytes());
            raw.extend_from_slice(payload);
            send_raw_with_fds(a.as_raw_fd(), &raw[..1], &[r.as_raw_fd()]).unwrap();
            drop(r);
            send_raw_with_fds(a.as_raw_fd(), &raw[1..], &[]).unwrap();
            let err = recv_frame(&b).await.unwrap_err();
            assert!(matches!(err, WireError::InvalidJson(_)), "got {err:?}");
        }
        assert_eq!(count_open_fds(), start_fds);

        // 5. Unmatched response ID with FD -> UnmatchedResponse { had_fd: true }, FD closed.
        {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Client), None, None)
                    .await
                    .unwrap();
                let (r, _w) = make_pipe().unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p99","result":{"transfer":"p99","fd":"read"}}),
                    Some(r),
                    None,
                )
                .await
                .unwrap();
            });

            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Client,
                None,
                ClientConfig::default(),
            )
            .await
            .unwrap();
            let err = conn.wait_closed().await.unwrap_err();
            assert!(
                matches!(
                    err,
                    Error::Wire(WireError::UnmatchedResponse { ref id, had_fd: true }) if id == "p99"
                ),
                "got {err:?}"
            );
            broker.await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);

        // 6. Out-of-order / leading-zero core request IDs rejected.
        {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"c01","method":"provider.describe","params":{}}),
                    None,
                    None,
                )
                .await
                .unwrap();
            });

            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Provider,
                Some(std::sync::Arc::new(TestEchoProvider)),
                ClientConfig::default(),
            )
            .await
            .unwrap();
            let err = conn.wait_closed().await.unwrap_err();
            assert!(
                matches!(err, Error::Wire(WireError::InvalidRequestId(ref id)) if id == "c01"),
                "got {err:?}"
            );
            broker.await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);
    });
}

#[test]
fn test_interop_provider_example_all_modes() {
    run(async {
        let dir = tempdir().unwrap();

        // Helper to accept one connection on a fresh socket path.
        async fn accept_one(listener: AsyncFd<UnixListener>) -> AsyncFd<UnixStream> {
            let stream = loop {
                let mut guard = listener.readable().await.unwrap();
                match listener.get_ref().accept() {
                    Ok((s, _)) => break s,
                    Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                        guard.clear_ready();
                        continue;
                    }
                    Err(e) => panic!("accept failed: {e}"),
                }
            };
            stream.set_nonblocking(true).unwrap();
            AsyncFd::new(stream).unwrap()
        }

        let example_bin = std::env::current_exe()
            .expect("locate current test executable")
            .parent()
            .and_then(|deps_dir| deps_dir.parent())
            .expect("resolve cargo profile directory from test executable path")
            .join("examples")
            .join(format!("interop_provider{}", std::env::consts::EXE_SUFFIX));
        assert!(
            example_bin.is_file(),
            "compiled example binary not found at {}; run `cargo test` or `cargo build --example interop_provider` first when running filtered tests",
            example_bin.display()
        );

        async fn run_example(
            bin: std::path::PathBuf,
            args: Vec<String>,
        ) -> std::process::ExitStatus {
            tokio::task::spawn_blocking(move || {
                std::process::Command::new(&bin)
                    .args(&args)
                    .status()
                    .unwrap_or_else(|e| panic!("failed to launch {}: {e}", bin.display()))
            })
            .await
            .unwrap()
        }

        // 1. rpc mode (also verifies default mode when omitted)
        {
            let sock_path = dir.path().join("rpc.sock");
            let listener = UnixListener::bind(&sock_path).unwrap();
            listener.set_nonblocking(true).unwrap();
            let async_listener = AsyncFd::new(listener).unwrap();

            let broker = tokio::spawn(async move {
                let sock = accept_one(async_listener).await;
                let h = recv_frame(&sock).await.unwrap().unwrap();
                assert_eq!(h.value["id"], "p1");
                assert_eq!(h.value["params"], json!({"version": 1, "role": "provider"}));
                send_frame(&sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();

                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","id":"c1","method":"provider.describe","params":{}}),
                    None,
                    None,
                )
                .await
                .unwrap();
                let desc = recv_frame(&sock).await.unwrap().unwrap();
                assert_eq!(desc.value["id"], "c1");
                assert_eq!(
                    desc.value["result"],
                    json!({"commands": {"test.echo": {
                        "description": "Phase 2 interop echo command",
                        "required": {"marker": {"type": "string", "description": "Nonempty marker echoed by test.echo"}},
                        "optional": {}
                    }}})
                );

                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","id":"c2","method":"provider.invoke","params":{"command":"test.echo","args":{"marker":"example-marker"},"timeout_ms":5000}}),
                    None,
                    None,
                )
                .await
                .unwrap();
                let nested = recv_frame(&sock).await.unwrap().unwrap();
                assert_eq!(nested.value["id"], "p2");
                assert_eq!(nested.value["method"], "status.get");
                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","id":"p2","result":{"ok":true}}),
                    None,
                    None,
                )
                .await
                .unwrap();
                let inv = recv_frame(&sock).await.unwrap().unwrap();
                assert_eq!(inv.value["id"], "c2");
                assert_eq!(
                    inv.value["result"],
                    json!({
                        "status": {"ok": true},
                        "args": {"marker": "example-marker"},
                        "marker": "example-marker",
                        "timeout_ms": 5000
                    })
                );
                let _ = sock.get_ref().shutdown(Shutdown::Both);
            });

            let status = run_example(
                example_bin.clone(),
                vec![sock_path.to_string_lossy().into_owned(), "rpc".to_owned()],
            )
            .await;
            assert!(status.success(), "rpc mode failed: {status}");
            broker.await.unwrap();
        }

        // 2. fds mode (reverse order + notifications)
        {
            let sock_path = dir.path().join("fds.sock");
            let listener = UnixListener::bind(&sock_path).unwrap();
            listener.set_nonblocking(true).unwrap();
            let async_listener = AsyncFd::new(listener).unwrap();

            let broker = tokio::spawn(async move {
                let sock = accept_one(async_listener).await;
                let _ = recv_frame(&sock).await.unwrap().unwrap();
                send_frame(&sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();
                let r2 = recv_frame(&sock).await.unwrap().unwrap();
                let r3 = recv_frame(&sock).await.unwrap().unwrap();
                assert_eq!(r2.value["id"], "p2");
                assert_eq!(r3.value["id"], "p3");

                let (rd2, wr2) = make_pipe().unwrap();
                let (rd3, wr3) = make_pipe().unwrap();
                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","id":"p3","result":{"transfer":"p3","fd":"read"}}),
                    Some(rd3),
                    None,
                )
                .await
                .unwrap();
                std::fs::File::from(wr3).write_all(b"three").unwrap();
                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p3","status":"completed","bytes":5,"result":{}}}),
                    None,
                    None,
                )
                .await
                .unwrap();
                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                    Some(rd2),
                    None,
                )
                .await
                .unwrap();
                std::fs::File::from(wr2).write_all(b"two").unwrap();
                send_frame(
                    &sock,
                    &json!({"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p2","status":"completed","bytes":3,"result":{}}}),
                    None,
                    None,
                )
                .await
                .unwrap();
            });

            let status = run_example(
                example_bin.clone(),
                vec![sock_path.to_string_lossy().into_owned(), "fds".to_owned()],
            )
            .await;
            assert!(status.success(), "fds mode failed: {status}");
            broker.await.unwrap();
        }

        // 3. malformed mode (extra FD -> must exit non-zero)
        {
            let sock_path = dir.path().join("malformed.sock");
            let listener = UnixListener::bind(&sock_path).unwrap();
            listener.set_nonblocking(true).unwrap();
            let async_listener = AsyncFd::new(listener).unwrap();

            let broker = tokio::spawn(async move {
                let sock = accept_one(async_listener).await;
                let _ = recv_frame(&sock).await.unwrap().unwrap();
                send_frame(&sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();
                let _ = recv_frame(&sock).await.unwrap().unwrap();
                let _ = recv_frame(&sock).await.unwrap().unwrap();

                let bytes = encode_frame(
                    &json!({"jsonrpc":"2.0","id":"p3","result":{"transfer":"p3","fd":"read"}}),
                )
                .unwrap();
                let (rd1, _wr1) = make_pipe().unwrap();
                let (rd2, _wr2) = make_pipe().unwrap();
                let _ = send_raw_with_fds(
                    sock.as_raw_fd(),
                    &bytes[..1],
                    &[rd1.as_raw_fd(), rd2.as_raw_fd()],
                );
                drop(rd1);
                drop(rd2);
                let _ = send_raw_with_fds(sock.as_raw_fd(), &bytes[1..], &[]);
            });

            let status = run_example(
                example_bin.clone(),
                vec![
                    sock_path.to_string_lossy().into_owned(),
                    "malformed".to_owned(),
                ],
            )
            .await;
            assert_eq!(
                status.code(),
                Some(1),
                "malformed mode should fail with exit 1"
            );
            broker.await.unwrap();
        }

        // 4. Invalid CLI mode -> exit code 2
        {
            let status = run_example(
                example_bin.clone(),
                vec!["/tmp/unused.sock".to_owned(), "bogus".to_owned()],
            )
            .await;
            assert_eq!(status.code(), Some(2));
        }
    });
}

#[test]
fn test_cancel_during_enqueue_backpressure_does_not_leak_pending() {
    run_isolated_fd_check(async {
        let (server_sock, client_stream) = UnixStream::pair().unwrap();
        // Shrink send buffer so a few large frames deterministically saturate the socket
        // and backpressure `writer_tx` (capacity 1).
        let small_buf: libc::c_int = 4096;
        unsafe {
            libc::setsockopt(
                client_stream.as_raw_fd(),
                libc::SOL_SOCKET,
                libc::SO_SNDBUF,
                (&small_buf as *const libc::c_int).cast(),
                size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
        server_sock.set_nonblocking(true).unwrap();
        let server_sock = AsyncFd::new(server_sock).unwrap();

        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel::<()>();
        let broker = tokio::spawn(async move {
            let hello = recv_frame(&server_sock).await.unwrap().unwrap();
            assert_eq!(hello.value["id"], "p1");
            send_frame(&server_sock, &hello_reply(Role::Client), None, None)
                .await
                .unwrap();

            // Pause reading until the client has saturated the write queue and cancelled a call.
            resume_rx.await.unwrap();

            // Drain all filler notifications, then expect the next real RPC to be exactly "p2"
            // (proving cancelled enqueue consumed neither a sequence ID nor a pending entry).
            loop {
                let frame = recv_frame(&server_sock).await.unwrap().unwrap();
                if frame.value.get("id").is_some() {
                    assert_eq!(frame.value["id"], "p2");
                    assert_eq!(frame.value["method"], "status.get");
                    send_frame(
                        &server_sock,
                        &json!({"jsonrpc":"2.0","id":"p2","result":{"ok":true}}),
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                    break;
                }
            }
        });

        let config = ClientConfig {
            write_queue_capacity: 1,
            write_timeout: Duration::from_secs(5),
            ..ClientConfig::default()
        };
        let conn = Connection::from_stream_with_config(client_stream, Role::Client, None, config)
            .await
            .unwrap();
        let client = conn.client();

        // Fill kernel send buffer + 1-slot write queue with notifications until send blocks.
        let filler = "x".repeat(32 * 1024);
        let mut saturated = false;
        for _ in 0..32 {
            match tokio::time::timeout(
                Duration::from_millis(20),
                client.notify("fill", json!({ "pad": &filler })),
            )
            .await
            {
                Ok(Ok(())) => {}
                Ok(Err(e)) => panic!("unexpected notify error: {e}"),
                Err(_) => {
                    saturated = true;
                    break;
                }
            }
        }
        assert!(saturated, "expected write queue to saturate");

        // Now issue a request that blocks awaiting write-queue capacity, then cancel it!
        let cancelled = tokio::time::timeout(
            Duration::from_millis(30),
            client.call("status.get", json!({})),
        )
        .await;
        assert!(
            cancelled.is_err(),
            "expected call to block on full write queue"
        );
        assert_eq!(
            client.pending_count(),
            0,
            "cancelled enqueue must not leak a pending entry"
        );
        let expired = tokio::time::timeout(
            Duration::from_secs(1),
            client.call_with_timeout("status.get", json!({}), Duration::from_millis(30)),
        )
        .await
        .expect("call deadline must include writer queue admission");
        assert!(matches!(expired, Err(Error::Timeout)));
        assert_eq!(client.pending_count(), 0);

        // Resume server draining and confirm next request succeeds cleanly as p2.
        let _ = resume_tx.send(());
        let status = client.status_get().await.unwrap();
        assert_eq!(status, json!({"ok": true}));
        assert_eq!(client.pending_count(), 0);

        conn.close().await;
        broker.await.unwrap();
    });
}

#[test]
fn test_bounded_pending_calls_and_provider_callbacks() {
    run_isolated_fd_check(async {
        let start_fds = count_open_fds();

        // 1. Bounded pending outbound requests
        {
            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Client), None, None)
                    .await
                    .unwrap();
                let r2 = recv_frame(&server_sock).await.unwrap().unwrap();
                let r3 = recv_frame(&server_sock).await.unwrap().unwrap();
                assert_eq!(r2.value["id"], "p2");
                assert_eq!(r3.value["id"], "p3");
                let (rd2, wr2) = make_pipe().unwrap();
                let (rd3, wr3) = make_pipe().unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
                    Some(rd2),
                    None,
                )
                .await
                .unwrap();
                send_frame(
                    &server_sock,
                    &json!({"jsonrpc":"2.0","id":"p3","result":{"transfer":"p3","fd":"read"}}),
                    Some(rd3),
                    None,
                )
                .await
                .unwrap();
                drop(wr2);
                drop(wr3);
            });

            let config = ClientConfig {
                max_pending_requests: 2,
                ..ClientConfig::default()
            };
            let conn =
                Connection::from_stream_with_config(client_stream, Role::Client, None, config)
                    .await
                    .unwrap();
            let client = conn.client();

            let o2 = client
                .start_transfer_open(TransferOpenParams::vm_download("a", None))
                .await
                .unwrap();
            let o3 = client
                .start_transfer_open(TransferOpenParams::vm_download("b", None))
                .await
                .unwrap();
            assert_eq!(client.pending_count(), 2);

            let err = client
                .start_transfer_open(TransferOpenParams::vm_download("c", None))
                .await
                .err()
                .expect("3rd concurrent pending call should fail");
            assert!(matches!(err, Error::Capacity), "got {err:?}");
            assert_eq!(client.pending_count(), 2);

            let _ = tokio::try_join!(o2, o3).unwrap();
            assert_eq!(client.pending_count(), 0);
            conn.close().await;
            broker.await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);

        // 2. Bounded concurrent provider callbacks
        {
            struct BlockingProvider {
                release: std::sync::Arc<tokio::sync::Notify>,
            }
            impl Provider for BlockingProvider {
                fn describe(
                    &self,
                    _client: Client,
                ) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
                    Box::pin(async move { Ok(ProviderDescription::default()) })
                }
                fn invoke(
                    &self,
                    _req: InvokeRequest,
                    _client: Client,
                ) -> BoxFuture<'_, Result<Value, RpcError>> {
                    let release = self.release.clone();
                    Box::pin(async move {
                        release.notified().await;
                        Ok(json!({"done": true}))
                    })
                }
            }

            let (server_sock, client_stream) = UnixStream::pair().unwrap();
            server_sock.set_nonblocking(true).unwrap();
            let server_sock = AsyncFd::new(server_sock).unwrap();

            let broker = tokio::spawn(async move {
                let _ = recv_frame(&server_sock).await.unwrap().unwrap();
                send_frame(&server_sock, &hello_reply(Role::Provider), None, None)
                    .await
                    .unwrap();
                // Send 3 concurrent invokes when max_concurrent_callbacks == 2.
                for id in ["c1", "c2", "c3"] {
                    send_frame(
                        &server_sock,
                        &json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "method": "provider.invoke",
                            "params": {
                                "command": "test.echo",
                                "args": {"marker": "blocking-marker"},
                                "timeout_ms": 5000
                            }
                        }),
                        None,
                        None,
                    )
                    .await
                    .unwrap();
                }
                // The third invoke gets a bounded busy reply; the first two stay running.
                let busy = recv_frame(&server_sock).await.unwrap().unwrap();
                assert_eq!(busy.value["id"], "c3");
                assert_eq!(
                    busy.value["error"]["code"],
                    amused_sdk::client::BUSY_ERROR_CODE
                );
                assert_eq!(busy.value["error"]["data"]["kind"], "busy");
                // Closing the broker cancels the two blocked handlers.
            });

            let release = std::sync::Arc::new(tokio::sync::Notify::new());
            let config = ClientConfig {
                max_concurrent_callbacks: 2,
                ..ClientConfig::default()
            };
            let conn = Connection::from_stream_with_config(
                client_stream,
                Role::Provider,
                Some(std::sync::Arc::new(BlockingProvider {
                    release: release.clone(),
                })),
                config,
            )
            .await
            .unwrap();
            broker.await.unwrap();
            conn.wait_closed().await.unwrap();
        }
        assert_eq!(count_open_fds(), start_fds);
    });
}

#[test]
fn test_partial_frame_timeout_without_closing_idle_provider() {
    run_isolated_fd_check(async {
        let (server_sock, client_stream) = UnixStream::pair().unwrap();
        server_sock.set_nonblocking(true).unwrap();
        let server_sock = AsyncFd::new(server_sock).unwrap();

        let broker = tokio::spawn(async move {
            let _ = recv_frame(&server_sock).await.unwrap().unwrap();
            send_frame(&server_sock, &hello_reply(Role::Provider), None, None)
                .await
                .unwrap();

            // Stay idle for 220ms (> 2x partial_frame_timeout of 80ms); provider must stay open!
            tokio::time::sleep(Duration::from_millis(220)).await;

            send_frame(
                &server_sock,
                &json!({"jsonrpc":"2.0","id":"c1","method":"provider.describe","params":{}}),
                None,
                None,
            )
            .await
            .unwrap();
            let desc = recv_frame(&server_sock).await.unwrap().unwrap();
            assert_eq!(desc.value["id"], "c1");

            // Now send byte 0 WITH a pipe FD and stall (never sending bytes 1..3).
            let raw = encode_frame(
                &json!({"jsonrpc":"2.0","id":"c2","method":"provider.describe","params":{}}),
            )
            .unwrap();
            let (r, w) = make_pipe().unwrap();
            send_raw_with_fds(server_sock.as_raw_fd(), &raw[..1], &[r.as_raw_fd()]).unwrap();
            drop(r);

            // Keep socket open long enough for the 80ms partial-frame deadline to fire.
            tokio::time::sleep(Duration::from_millis(250)).await;
            drop(w);
        });

        let config = ClientConfig {
            partial_frame_timeout: Duration::from_millis(80),
            ..ClientConfig::default()
        };
        let conn = Connection::from_stream_with_config(
            client_stream,
            Role::Provider,
            Some(std::sync::Arc::new(TestEchoProvider)),
            config,
        )
        .await
        .unwrap();

        let err = conn.wait_closed().await.unwrap_err();
        assert!(
            matches!(err, Error::Wire(WireError::ReadTimeout)),
            "expected ReadTimeout on stalled partial frame, got {err:?}"
        );
        broker.await.unwrap();
    });
}
