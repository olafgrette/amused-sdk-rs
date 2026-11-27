//! Client lifecycle: local frame limits, callback failures and saturation,
//! request deadlines, notification interruption, role checks, grants, and
//! shutdown cancellation. Each case runs against an in-process socketpair peer.

use std::os::unix::net::UnixStream;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use amused_sdk::client::{BUSY_ERROR_CODE, INTERNAL_ERROR_CODE};
use amused_sdk::wire::{recv_frame, send_frame};
use amused_sdk::{
    BoxFuture, Client, ClientConfig, Connection, Error, InvokeRequest, Provider,
    ProviderDescription, Role, RpcError, TransferOpenParams, MAX_FRAME_LEN,
};
use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::sync::{mpsc, Notify};

fn open_fds() -> usize {
    std::fs::read_dir("/proc/self/fd").unwrap().count()
}

fn run<F: std::future::Future<Output = ()>>(f: F) {
    // A mutex cannot stop the parallel test harness from opening its own FDs.
    // Run each measured case in a separate process with one test thread.
    let thread = std::thread::current();
    let case = thread.name().expect("named test thread");
    if std::env::var("AMUSED_LIFECYCLE_CASE").as_deref() != Ok(case) {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", case, "--test-threads=1", "--nocapture"])
            .env("AMUSED_LIFECYCLE_CASE", case)
            .output()
            .unwrap();
        let stdout = String::from_utf8_lossy(&output.stdout);
        assert!(
            output.status.success() && stdout.contains("1 passed;"),
            "{case}: {stdout}{}",
            String::from_utf8_lossy(&output.stderr)
        );
        return;
    }
    let before = open_fds();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(f);
    assert_eq!(open_fds(), before, "descriptor count changed");
}

type Peer = AsyncFd<UnixStream>;

/// Connect over a socketpair and answer `hello` with `role` and `operations`.
async fn connect(
    role: Role,
    operations: &[&str],
    provider: Option<Arc<dyn Provider>>,
    config: ClientConfig,
) -> (Peer, Connection) {
    let (server, client) = UnixStream::pair().unwrap();
    server.set_nonblocking(true).unwrap();
    let server = AsyncFd::new(server).unwrap();
    let ops: Vec<&str> = operations.to_vec();
    let handshake = async {
        let hello = recv_frame(&server).await.unwrap().unwrap();
        assert_eq!(hello.value["id"], "p1");
        send_frame(
            &server,
            &json!({"jsonrpc":"2.0","id":"p1","result":{
                "version":1,"role":role,"grants":{"operations":ops}}}),
            None,
            None,
        )
        .await
        .unwrap();
    };
    let (conn, ()) = tokio::join!(
        Connection::from_stream_with_config(client, role, provider, config),
        handshake
    );
    (server, conn.unwrap())
}

async fn recv(peer: &Peer) -> Value {
    tokio::time::timeout(Duration::from_secs(5), recv_frame(peer))
        .await
        .expect("peer frame timed out")
        .unwrap()
        .expect("unexpected EOF")
        .value
}

async fn send(peer: &Peer, value: Value) {
    send_frame(peer, &value, None, None).await.unwrap();
}

fn invoke(id: &str, command: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":"provider.invoke",
        "params":{"command":command,"args":{},"timeout_ms":5000}})
}

fn big_string() -> String {
    "a".repeat(MAX_FRAME_LEN + 1)
}

#[test]
fn observed_eof_rejects_notifications_on_existing_handle() {
    run(async {
        let (peer, conn) =
            connect(Role::Client, &["status.get"], None, ClientConfig::default()).await;
        let client = conn.client();
        let requester = client.clone();
        let pending = tokio::spawn(async move { requester.status_get().await });
        assert_eq!(recv(&peer).await["id"], "p2");
        peer.get_ref().shutdown(std::net::Shutdown::Write).unwrap();
        assert!(matches!(
            pending.await.unwrap(),
            Err(Error::ConnectionClosed)
        ));
        assert!(matches!(
            client.notify("example", json!({})).await,
            Err(Error::ConnectionClosed)
        ));
        assert!(
            tokio::time::timeout(Duration::from_secs(1), recv_frame(&peer))
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        conn.wait_closed().await.unwrap();
    });
}

#[test]
fn timed_out_open_drains_late_descriptor_and_keeps_serving() {
    run(async {
        let config = ClientConfig {
            request_timeout: Duration::from_millis(100),
            ..Default::default()
        };
        let (peer, conn) =
            connect(Role::Client, &["vm.download", "status.get"], None, config).await;
        let client = conn.client();
        let open = client
            .start_transfer_open(TransferOpenParams::vm_download("test", None))
            .await
            .unwrap();
        assert_eq!(recv(&peer).await["id"], "p2");
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(2), open)
                .await
                .unwrap(),
            Err(Error::Timeout)
        ));
        let baseline = open_fds();
        let (r, w) = amused_sdk::wire::make_pipe().unwrap();
        send_frame(
            &peer,
            &json!({"jsonrpc":"2.0","id":"p2","result":{"transfer":"p2","fd":"read"}}),
            Some(r),
            None,
        )
        .await
        .unwrap();
        drop(w);
        let task = tokio::spawn(async move { client.status_get().await });
        assert_eq!(recv(&peer).await["id"], "p3");
        send(&peer, json!({"jsonrpc":"2.0","id":"p3","result":{}})).await;
        task.await.unwrap().unwrap();
        assert_eq!(open_fds(), baseline);
        conn.close().await;
    });
}

struct TestProvider {
    started: Arc<Notify>,
    dropped: Arc<AtomicBool>,
}

impl TestProvider {
    fn new() -> Self {
        Self {
            started: Arc::new(Notify::new()),
            dropped: Arc::new(AtomicBool::new(false)),
        }
    }
}

struct SetOnDrop(Arc<AtomicBool>);

impl Drop for SetOnDrop {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

impl Provider for TestProvider {
    fn describe(&self, _client: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>> {
        Box::pin(async { Ok(ProviderDescription::default()) })
    }

    fn invoke(
        &self,
        request: InvokeRequest,
        _client: Client,
    ) -> BoxFuture<'_, Result<Value, RpcError>> {
        if request.command == "panic_before_poll" {
            panic!("intentional panic constructing the future");
        }
        Box::pin(async move {
            match request.command.as_str() {
                "big" => Ok(json!({"blob": big_string()})),
                "big_error" => Err(RpcError::new(-32000, big_string())),
                "panic" => panic!("intentional test panic"),
                "block" => {
                    let _guard = SetOnDrop(self.dropped.clone());
                    self.started.notify_one();
                    std::future::pending::<()>().await;
                    unreachable!()
                }
                _ => Ok(json!({"ok": true})),
            }
        })
    }
}

#[test]
fn oversized_call_and_notify_fail_locally_without_harming_other_calls() {
    run(async {
        let (peer, conn) = connect(
            Role::Client,
            &["status.get", "x"],
            None,
            ClientConfig::default(),
        )
        .await;
        let client = conn.client();

        let c2 = client.clone();
        let inflight = tokio::spawn(async move { c2.status_get().await });
        let first = recv(&peer).await;
        assert_eq!(first["id"], "p2");

        let err = client
            .call("x", json!({"blob": big_string()}))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::FrameTooLarge { limit, .. } if limit == MAX_FRAME_LEN));
        let err = client
            .notify("note", json!({"blob": big_string()}))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::FrameTooLarge { .. }), "got {err:?}");
        assert_eq!(client.pending_count(), 1);

        send(&peer, json!({"jsonrpc":"2.0","id":"p2","result":{"ok":1}})).await;
        assert_eq!(inflight.await.unwrap().unwrap(), json!({"ok": 1}));

        // Nothing was written and no ID was consumed by the rejected call.
        let c3 = client.clone();
        let next = tokio::spawn(async move { c3.call("x", json!({})).await });
        let frame = recv(&peer).await;
        assert_eq!(frame["id"], "p3");
        assert_eq!(frame["method"], "x");
        send(&peer, json!({"jsonrpc":"2.0","id":"p3","result":{}})).await;
        next.await.unwrap().unwrap();

        drop(peer);
        conn.wait_closed().await.unwrap();
    });
}

#[test]
fn oversized_and_panicking_callbacks_get_bounded_error_replies() {
    run(async {
        let provider: Arc<dyn Provider> = Arc::new(TestProvider::new());
        let (peer, conn) =
            connect(Role::Provider, &[], Some(provider), ClientConfig::default()).await;

        for (id, command, kind) in [
            ("c1", "big", "too_large"),
            ("c2", "big_error", "too_large"),
            ("c3", "panic_before_poll", "panic"),
            ("c4", "panic", "panic"),
        ] {
            send(&peer, invoke(id, command)).await;
            let reply = recv(&peer).await;
            assert_eq!(reply["id"], id);
            assert_eq!(reply["error"]["code"], INTERNAL_ERROR_CODE);
            assert_eq!(reply["error"]["data"]["kind"], kind);
        }

        // The connection still serves callbacks.
        send(&peer, invoke("c5", "echo")).await;
        let reply = recv(&peer).await;
        assert_eq!(
            reply,
            json!({"jsonrpc":"2.0","id":"c5","result":{"ok":true}})
        );

        drop(peer);
        conn.wait_closed().await.unwrap();
    });
}

#[test]
fn saturated_callbacks_get_busy_and_shutdown_cancels_running_handlers() {
    run(async {
        let provider = TestProvider::new();
        let started = provider.started.clone();
        let dropped = provider.dropped.clone();
        let config = ClientConfig {
            max_concurrent_callbacks: 1,
            ..ClientConfig::default()
        };
        let (peer, conn) = connect(Role::Provider, &[], Some(Arc::new(provider)), config).await;

        send(&peer, invoke("c1", "block")).await;
        started.notified().await;
        send(&peer, invoke("c2", "echo")).await;
        let busy = recv(&peer).await;
        assert_eq!(busy["id"], "c2");
        assert_eq!(busy["error"]["code"], BUSY_ERROR_CODE);
        assert_eq!(busy["error"]["data"]["kind"], "busy");
        assert!(!dropped.load(Ordering::SeqCst));

        conn.close().await;
        assert!(
            dropped.load(Ordering::SeqCst),
            "close must cancel the handler"
        );
        assert!(recv_frame(&peer).await.unwrap().is_none());
    });
}

#[test]
fn call_timeout_keeps_the_id_until_the_late_reply_drains() {
    run(async {
        let config = ClientConfig {
            request_timeout: Duration::from_millis(50),
            ..ClientConfig::default()
        };
        let (peer, conn) = connect(Role::Client, &["status.get"], None, config).await;
        let client = conn.client();

        let err = client.status_get().await.unwrap_err();
        assert!(matches!(err, Error::Timeout), "got {err:?}");
        assert_eq!(recv(&peer).await["id"], "p2");
        assert_eq!(client.pending_count(), 1);

        // The late reply is drained, not treated as unmatched.
        send(&peer, json!({"jsonrpc":"2.0","id":"p2","result":{}})).await;
        tokio::time::timeout(Duration::from_secs(5), async {
            while client.pending_count() != 0 {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("late reply was not drained");
        let c2 = client.clone();
        let next = tokio::spawn(async move {
            c2.call_with_timeout("status.get", json!({}), Duration::from_secs(5))
                .await
        });
        assert_eq!(recv(&peer).await["id"], "p3");
        assert_eq!(client.pending_count(), 1);
        send(
            &peer,
            json!({"jsonrpc":"2.0","id":"p3","result":{"ok":true}}),
        )
        .await;
        assert_eq!(next.await.unwrap().unwrap(), json!({"ok": true}));
        assert_eq!(client.pending_count(), 0);

        drop(peer);
        conn.wait_closed().await.unwrap();
    });
}

#[test]
fn slow_notification_receiver_is_interrupted_without_closing_rpc() {
    run(async {
        let (tx, mut rx) = mpsc::channel(1);
        let config = ClientConfig {
            notification_tx: Some(tx),
            ..ClientConfig::default()
        };
        let (peer, conn) = connect(Role::Client, &["status.get"], None, config).await;
        let client = conn.client();

        for n in 0..3 {
            send(
                &peer,
                json!({"jsonrpc":"2.0","method":"notice","params":{"n":n}}),
            )
            .await;
        }
        let c2 = client.clone();
        let call = tokio::spawn(async move { c2.status_get().await });
        assert_eq!(recv(&peer).await["id"], "p2");
        send(
            &peer,
            json!({"jsonrpc":"2.0","id":"p2","result":{"ok":true}}),
        )
        .await;
        assert_eq!(call.await.unwrap().unwrap(), json!({"ok": true}));

        let first = rx.recv().await.unwrap();
        assert_eq!(first.params, json!({"n": 0}));
        assert!(
            rx.recv().await.is_none(),
            "stream must end after interruption"
        );
        assert!(client.notifications_interrupted());
        assert_eq!(client.notifications_dropped(), 2);

        drop(peer);
        conn.wait_closed().await.unwrap();
    });
}

#[test]
fn client_role_rejects_callbacks() {
    run(async {
        let (a, b) = UnixStream::pair().unwrap();
        let err = Connection::from_stream_with_config(
            b,
            Role::Client,
            Some(Arc::new(TestProvider::new())),
            ClientConfig::default(),
        )
        .await
        .err()
        .unwrap();
        assert!(matches!(err, Error::Usage(_)), "got {err:?}");
        drop(a);

        let (peer, conn) =
            connect(Role::Client, &["status.get"], None, ClientConfig::default()).await;
        send(&peer, invoke("c1", "echo")).await;
        let reply = recv(&peer).await;
        assert_eq!(reply["id"], "c1");
        assert_eq!(reply["error"]["code"], -32601);

        // RPC continues after the rejected callback.
        let client = conn.client();
        let call = tokio::spawn(async move { client.status_get().await });
        assert_eq!(recv(&peer).await["id"], "p2");
        send(&peer, json!({"jsonrpc":"2.0","id":"p2","result":{}})).await;
        call.await.unwrap().unwrap();

        drop(peer);
        conn.wait_closed().await.unwrap();
    });
}

#[test]
fn ungranted_operations_are_denied_before_enqueue() {
    run(async {
        let (peer, conn) =
            connect(Role::Client, &["status.get"], None, ClientConfig::default()).await;
        let client = conn.client();
        assert!(client.is_granted("status.get"));
        assert!(!client.is_granted("vm.download"));
        assert_eq!(
            client.granted_operations().iter().collect::<Vec<_>>(),
            vec!["status.get"]
        );
        assert_eq!(client.hello().operations, conn.hello_result().operations);

        let err = client.call("muse.chat.send", json!({})).await.unwrap_err();
        assert!(matches!(&err, Error::Denied { operation } if operation == "muse.chat.send"));
        let err = client
            .start_transfer_open(TransferOpenParams::vm_download("a", None))
            .await
            .err()
            .unwrap();
        assert!(matches!(&err, Error::Denied { operation } if operation == "vm.download"));
        let err = client.call("transfer.open", json!({})).await.unwrap_err();
        assert!(matches!(err, Error::Usage(_)), "got {err:?}");
        assert_eq!(client.pending_count(), 0);

        // Nothing reached the wire: the next granted call is p2.
        let c2 = client.clone();
        let call = tokio::spawn(async move { c2.status_get().await });
        let frame = recv(&peer).await;
        assert_eq!(frame["id"], "p2");
        assert_eq!(frame["method"], "status.get");
        send(&peer, json!({"jsonrpc":"2.0","id":"p2","result":{}})).await;
        call.await.unwrap().unwrap();

        drop(peer);
        conn.wait_closed().await.unwrap();
    });
}
