use std::io::Write;
use std::os::unix::net::UnixStream;
use std::time::Duration;

use amused_sdk::wire::{recv_frame, send_frame};
use amused_sdk::{
    ChatError, ChatSendError, ChatSubscription, Client, ClientConfig, Connection, Error,
    MediaDestination, Role,
};
use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio::time::timeout;

const LIMIT: Duration = Duration::from_secs(2);
const OPS: &[&str] = &[
    "chat.lookup",
    "chat.send_text",
    "chat.subscribe",
    "chat.unsubscribe",
    "status.get",
];

struct Peer(AsyncFd<UnixStream>);

impl Peer {
    async fn connect(ops: &[&str], config: ClientConfig) -> (Self, Connection) {
        let (server, client) = UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let peer = Self(AsyncFd::new(server).unwrap());
        let (connection, ()) = tokio::join!(
            Connection::from_stream_with_config(client, Role::Client, None, config),
            async {
                let hello = peer.request("hello").await;
                peer.reply(
                    &hello,
                    json!({"version":1,"role":"client","grants":{"operations":ops}}),
                )
                .await;
            }
        );
        (peer, connection.unwrap())
    }

    async fn send(&self, value: Value) {
        send_frame(&self.0, &value, None, None).await.unwrap();
    }

    async fn request(&self, method: &str) -> Value {
        let raw = timeout(LIMIT, recv_frame(&self.0))
            .await
            .expect("request deadline")
            .unwrap()
            .unwrap();
        assert!(raw.fd.is_none());
        assert_eq!(raw.value["method"], method);
        raw.value
    }

    async fn reply(&self, req: &Value, result: Value) {
        self.send(json!({"jsonrpc":"2.0","id":req["id"],"result":result}))
            .await;
    }

    async fn subscribe_reply(&self, req: &Value, id: &str) {
        self.reply(
            req,
            json!({"subscription_id":id,"session_id":req["params"]["session_id"],"main":false}),
        )
        .await;
    }

    async fn note(&self, method: &str, id: &str, session: &str, extra: Value) {
        let mut params = json!({"subscription_id":id,"session_id":session,"main":false});
        params
            .as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        self.send(json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await;
    }

    async fn event(&self, id: &str, session: &str, n: usize) {
        self.note("chat.event", id, session, json!({"event":{"n":n}}))
            .await;
    }

    async fn unsubscribe(&self, id: &str, session: &str) {
        let req = self.request("chat.unsubscribe").await;
        assert_eq!(req["params"], json!({"subscription_id":id}));
        self.reply(
            &req,
            json!({"subscription_id":id,"session_id":session,"main":false,"unsubscribed":true}),
        )
        .await;
    }

    async fn status(&self, client: &Client) {
        let (status, ()) = tokio::join!(client.status_get(), async {
            let req = self.request("status.get").await;
            self.reply(&req, json!({"healthy":true})).await;
        });
        assert_eq!(status.unwrap()["healthy"], true);
    }

    async fn open(&self, client: &Client, session: &'static str, id: &str) -> ChatSubscription {
        let open = subscribe(client, session);
        let req = self.request("chat.subscribe").await;
        assert_eq!(req["params"], json!({"session_id":session}));
        self.subscribe_reply(&req, id).await;
        self.note("chat.ready", id, session, json!({})).await;
        timeout(LIMIT, open).await.unwrap().unwrap().unwrap()
    }
}

fn subscribe(
    client: &Client,
    session: &'static str,
) -> JoinHandle<Result<ChatSubscription, ChatError>> {
    let client = client.clone();
    tokio::spawn(async move { client.subscribe_chat(session).await })
}

#[tokio::test]
async fn local_validation_and_grants_precede_dispatch() {
    let (peer, conn) = Peer::connect(&["chat.subscribe", "status.get"], Default::default()).await;
    let client = conn.client();
    for id in ["", "main/chat", "é", &"a".repeat(65)] {
        assert!(matches!(
            client.lookup_side_chat(id).await,
            Err(ChatError::Client(Error::Usage(_)))
        ));
        assert!(matches!(
            client.send_chat_text(id, "x").await,
            Err(ChatSendError::NotSent(Error::Usage(_)))
        ));
    }
    assert!(matches!(
        client.send_chat_text("S", "x").await,
        Err(ChatSendError::NotSent(Error::Denied { .. }))
    ));
    assert!(
        matches!(client.subscribe_chat("S").await, Err(ChatError::Client(Error::Denied {operation})) if operation == "chat.unsubscribe")
    );
    peer.status(&client).await;
}

#[tokio::test]
async fn lookup_and_send_validate_destination_and_acknowledgement() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let (lookup, ()) = tokio::join!(client.lookup_side_chat("S-1"), async {
        let req = peer.request("chat.lookup").await;
        assert_eq!(req["params"], json!({"session_id":"S-1"}));
        peer.reply(
            &req,
            json!({"main":false, "session_id":"S-1", "exists":true}),
        )
        .await;
    });
    assert!(lookup.unwrap());
    let (lookup, ()) = tokio::join!(client.lookup_side_chat("S-1"), async {
        let req = peer.request("chat.lookup").await;
        peer.reply(
            &req,
            json!({"main": false, "session_id":"OTHER", "exists":true}),
        )
        .await;
    });
    assert!(matches!(lookup, Err(ChatError::InvalidResponse(_))));
    for text in [" ", &"é".repeat(32769)] {
        assert!(matches!(
            client.send_chat_text("S-1", text).await,
            Err(ChatSendError::NotSent(Error::Usage(_)))
        ));
    }
    for (result, valid) in [
        (
            json!({"message_id":"U", "session_id":"S-1", "reply_to_message_id":"ALIAS", "is_thread":true}),
            true,
        ),
        (
            json!({"message_id":"", "session_id":"S-1", "is_thread":true}),
            false,
        ),
        (
            json!({"message_id":"U", "session_id":"other", "is_thread":true}),
            false,
        ),
        (
            json!({"message_id":"U", "session_id":"S-1", "is_thread":false}),
            false,
        ),
    ] {
        let (ack, ()) = tokio::join!(client.send_chat_text("S-1", "hé"), async {
            let req = peer.request("chat.send_text").await;
            assert_eq!(req["params"], json!({"session_id":"S-1","text":"hé"}));
            peer.reply(&req, result).await;
        });
        if valid {
            let ack = ack.unwrap();
            assert_eq!(
                (
                    ack.message_id.as_str(),
                    ack.session_id.as_str(),
                    ack.reply_to_message_id.as_deref()
                ),
                ("U", "S-1", Some("ALIAS"))
            );
        } else {
            assert!(matches!(
                ack,
                Err(ChatSendError::OutcomeUnknown(ChatError::InvalidResponse(_)))
            ));
        }
    }
    for alias in [None, Some(json!(null)), Some(json!("")), Some(json!(7))] {
        let (ack, ()) = tokio::join!(client.send_chat_text("S-1", "accepted"), async {
            let req = peer.request("chat.send_text").await;
            let mut ack = json!({"message_id":"U", "session_id":"S-1", "is_thread":true});
            if let Some(alias) = alias {
                ack["reply_to_message_id"] = alias;
            }
            peer.reply(&req, ack).await;
        });
        let ack = ack.unwrap();
        assert_eq!(ack.message_id, "U");
        assert_eq!(ack.reply_to_message_id, None);
    }
    peer.status(&client).await;
}

#[tokio::test]
async fn send_classifies_refusal_and_lost_replies_without_replaying() {
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            request_timeout: Duration::from_millis(120),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    for (code, data, refused) in [
        (-32000, json!({"kind":"upstream","status":403}), true),
        (-32004, json!({"kind":"unavailable"}), true),
        (-32000, json!({"kind":"outcome_unknown"}), false),
        (-32603, json!({"kind":"internal"}), false),
    ] {
        let (ack, ()) = tokio::join!(client.send_chat_text("S", "x"), async {
            let req = peer.request("chat.send_text").await;
            peer.send(json!({"jsonrpc":"2.0","id":req["id"],"error":{"code":code,"message":"failed","data":data}})).await;
        });
        assert!(matches!(
            (ack, refused),
            (Err(ChatSendError::Refused(_)), true) | (Err(ChatSendError::OutcomeUnknown(_)), false)
        ));
    }
    let (ack, late) = tokio::join!(
        client.send_chat_text("S", "x"),
        peer.request("chat.send_text")
    );
    assert!(matches!(
        ack,
        Err(ChatSendError::OutcomeUnknown(ChatError::Client(
            Error::Timeout
        )))
    ));
    peer.reply(&late, json!({})).await;
    peer.status(&client).await;
    let (ack, ()) = tokio::join!(client.send_chat_text("S", "x"), async {
        peer.request("chat.send_text").await;
        drop(peer);
    });
    assert!(matches!(
        ack,
        Err(ChatSendError::OutcomeUnknown(ChatError::Client(
            Error::ConnectionClosed
        )))
    ));
    assert!(matches!(
        client.send_chat_text("S", "x").await,
        Err(ChatSendError::NotSent(Error::ConnectionClosed))
    ));
}

#[tokio::test]
async fn simultaneous_opens_bind_early_notices_by_session_and_server_id() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let first = subscribe(&client, "S");
    let req_a = peer.request("chat.subscribe").await;
    let second = subscribe(&client, "S");
    let req_b = peer.request("chat.subscribe").await;
    peer.event("a", "OTHER", 99).await;
    peer.event("unknown", "S", 98).await;
    peer.event("a", "S", 1).await;
    peer.note("chat.ready", "b", "S", json!({})).await;
    peer.event("b", "S", 2).await;
    peer.subscribe_reply(&req_b, "b").await;
    peer.subscribe_reply(&req_a, "a").await;
    let mut b = timeout(LIMIT, second).await.unwrap().unwrap().unwrap();
    peer.status(&client).await;
    assert!(!first.is_finished());
    peer.note("chat.ready", "a", "S", json!({})).await;
    let mut a = first.await.unwrap().unwrap();
    peer.event("a", "OTHER", 97).await;
    peer.event("a", "S", 3).await;
    assert_eq!(a.next_event().await.unwrap(), json!({"n":1}));
    assert_eq!(a.next_event().await.unwrap(), json!({"n":3}));
    assert_eq!(b.next_event().await.unwrap(), json!({"n":2}));
    peer.note(
        "chat.terminated",
        "a",
        "S",
        json!({"reason":"error","error_kind":"HttpStreamError","status":503}),
    )
    .await;
    assert!(
        matches!(a.next_event().await,Err(ChatError::Terminated {reason, error_kind, status:Some(503)}) if reason=="error" && error_kind.as_deref()==Some("HttpStreamError"))
    );
    a.unsubscribe().await.unwrap();
    drop(conn);
    assert!(matches!(
        b.next_event().await,
        Err(ChatError::Client(Error::ConnectionClosed))
    ));
}

#[tokio::test]
async fn termination_before_reply_fails_readiness_without_hanging() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let open = subscribe(&client, "S");
    let req = peer.request("chat.subscribe").await;
    peer.note(
        "chat.terminated",
        "a",
        "S",
        json!({"reason":"error","error_kind":"HttpStreamError","status":404,"ready":false}),
    )
    .await;
    peer.subscribe_reply(&req, "a").await;
    assert!(
        matches!(timeout(LIMIT,open).await.unwrap().unwrap(), Err(ChatError::Terminated{reason,status:Some(404),..}) if reason=="error")
    );
    peer.status(&client).await;
}

#[tokio::test]
async fn public_subscribe_rejects_ready_then_ended_before_caller_resumes() {
    for before_reply in [true, false] {
        let (peer, conn) = Peer::connect(OPS, Default::default()).await;
        let client = conn.client();
        // Drive only until the open is queued, then hold the caller off the
        // executor until a status reply fences all prior notifications.
        let mut open = Box::pin(client.subscribe_chat("S"));
        let req = tokio::select! {
            r = peer.request("chat.subscribe") => r,
            r = &mut open => panic!("open returned early: {r:?}"),
        };
        if !before_reply {
            peer.subscribe_reply(&req, "a").await;
        }
        peer.note("chat.ready", "a", "S", json!({})).await;
        peer.note("chat.terminated", "a", "S", json!({"reason":"closed"}))
            .await;
        if before_reply {
            peer.subscribe_reply(&req, "a").await;
        }
        peer.status(&client).await;
        assert!(
            matches!(open.await, Err(ChatError::Terminated { reason, .. }) if reason == "closed")
        );
    }
}

#[tokio::test]
async fn simultaneous_opens_each_hold_64_events_without_blocking_raw_notifications() {
    let (raw, mut rx) = mpsc::channel(1);
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            notification_tx: Some(raw),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let a = subscribe(&client, "S");
    let req_a = peer.request("chat.subscribe").await;
    let b = subscribe(&client, "S");
    let req_b = peer.request("chat.subscribe").await;
    peer.note("chat.ready", "a", "S", json!({})).await;
    peer.note("chat.ready", "b", "S", json!({})).await;
    for n in 0..64 {
        peer.event("a", "S", n).await;
        peer.event("b", "S", n + 100).await;
    }
    peer.subscribe_reply(&req_b, "b").await;
    peer.subscribe_reply(&req_a, "a").await;
    let mut a = a.await.unwrap().unwrap();
    let mut b = b.await.unwrap().unwrap();
    for n in 0..64 {
        assert_eq!(a.next_event().await.unwrap()["n"], n);
        assert_eq!(b.next_event().await.unwrap()["n"], n + 100);
    }
    peer.send(json!({"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p99"}}))
        .await;
    assert_eq!(rx.recv().await.unwrap().method, "transfer.ended");
    assert!(!client.notifications_interrupted());
}

// Buffer two raw notices while either pending open could own their ID.
// Each status reply fences the reader before the next notice is written.
async fn bind_staged_raw(peer: &Peer, client: &Client) -> ChatSubscription {
    let typed = subscribe(client, "S");
    let req_t = peer.request("chat.subscribe").await;
    let raw = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .call("chat.subscribe", json!({"session_id":"S"}))
                .await
        }
    });
    let req_r = peer.request("chat.subscribe").await;
    peer.note("chat.ready", "r", "S", json!({})).await;
    peer.status(client).await;
    tokio::task::yield_now().await;
    peer.event("r", "S", 1).await;
    peer.status(client).await;
    tokio::task::yield_now().await;
    peer.subscribe_reply(&req_r, "r").await;
    raw.await.unwrap().unwrap();
    peer.subscribe_reply(&req_t, "t").await;
    peer.note("chat.ready", "t", "S", json!({})).await;
    typed.await.unwrap().unwrap()
}

async fn transfer_end(peer: &Peer) {
    peer.send(json!({"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p99"}}))
        .await;
}

#[tokio::test]
async fn active_raw_receiver_gets_replayed_notices_before_transfer_end() {
    let (tx, mut rx) = mpsc::channel(1);
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            notification_tx: Some(tx),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let receiver = tokio::spawn(async move {
        let mut seen = Vec::new();
        while let Some(note) = rx.recv().await {
            seen.push(note);
            if seen.len() == 3 {
                break;
            }
        }
        seen
    });
    let _typed = bind_staged_raw(&peer, &client).await;
    transfer_end(&peer).await;
    let seen = timeout(LIMIT, receiver).await.unwrap().unwrap();
    assert_eq!(
        seen.iter().map(|n| n.method.as_str()).collect::<Vec<_>>(),
        ["chat.ready", "chat.event", "transfer.ended"]
    );
    assert_eq!(seen[1].params["event"]["n"], 1);
    assert!(!client.notifications_interrupted());
}

#[tokio::test]
async fn paused_raw_replay_keeps_serving_rpc_and_drains_after_peer_eof() {
    let (tx, mut rx) = mpsc::channel(1);
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            notification_tx: Some(tx),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let _typed = bind_staged_raw(&peer, &client).await;
    transfer_end(&peer).await;
    peer.status(&client).await;
    // Resume the raw receiver between pieces of a control frame. A replay
    // wakeup must preserve the wire reader's position within that frame.
    let status = tokio::spawn({
        let client = client.clone();
        async move { client.status_get().await }
    });
    let req = peer.request("status.get").await;
    let frame = amused_sdk::wire::encode_frame(
        &json!({"jsonrpc":"2.0","id":req["id"],"result":"fragmented"}),
    )
    .unwrap();
    peer.0.get_ref().write_all(&frame[..1]).unwrap();
    tokio::task::yield_now().await;
    assert_eq!(rx.recv().await.unwrap().method, "chat.ready");
    tokio::task::yield_now().await;
    peer.0.get_ref().write_all(&frame[1..]).unwrap();
    assert_eq!(
        timeout(LIMIT, status).await.unwrap().unwrap().unwrap(),
        "fragmented"
    );
    peer.0
        .get_ref()
        .shutdown(std::net::Shutdown::Write)
        .unwrap();
    assert!(matches!(
        timeout(LIMIT, client.status_get()).await.unwrap(),
        Err(Error::ConnectionClosed)
    ));

    for method in ["chat.event", "transfer.ended"] {
        assert_eq!(
            timeout(LIMIT, rx.recv()).await.unwrap().unwrap().method,
            method
        );
    }
    timeout(LIMIT, conn.wait_closed()).await.unwrap().unwrap();
    assert!(rx.recv().await.is_none());
    assert!(!client.notifications_interrupted());
}

#[tokio::test]
async fn stalled_replay_ends_on_timeout_or_local_shutdown() {
    for local_close in [false, true] {
        let (tx, mut rx) = mpsc::channel(1);
        let (peer, conn) = Peer::connect(
            OPS,
            ClientConfig {
                notification_tx: Some(tx),
                request_timeout: if local_close {
                    Duration::from_secs(30)
                } else {
                    Duration::from_millis(150)
                },
                ..Default::default()
            },
        )
        .await;
        let client = conn.client();
        let _typed = bind_staged_raw(&peer, &client).await;
        transfer_end(&peer).await;
        peer.status(&client).await;
        if !local_close {
            timeout(LIMIT, async {
                while !client.notifications_interrupted() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap();
            peer.status(&client).await;
        }
        timeout(LIMIT, conn.close()).await.unwrap();
        assert!(client.notifications_interrupted());
        assert_eq!(client.notifications_dropped(), 2);
        assert_eq!(rx.recv().await.unwrap().method, "chat.ready");
        assert!(rx.recv().await.is_none());
    }
}

#[tokio::test]
async fn resolving_raw_and_typed_opens_on_one_session_delivers_only_owned_notices() {
    let (raw, mut rx) = mpsc::channel(3);
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            notification_tx: Some(raw),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let a = subscribe(&client, "S");
    let req_a = peer.request("chat.subscribe").await;
    let raw_open = tokio::spawn({
        let client = client.clone();
        async move {
            client
                .call("chat.subscribe", json!({"session_id":"S"}))
                .await
        }
    });
    let req_r = peer.request("chat.subscribe").await;
    for id in ["a", "r"] {
        peer.note("chat.ready", id, "S", json!({})).await;
        peer.event(id, "S", 0).await;
    }
    peer.subscribe_reply(&req_r, "r").await;
    raw_open.await.unwrap().unwrap();
    peer.event("r", "S", 1).await;
    for method in ["chat.ready", "chat.event", "chat.event"] {
        let n = rx.recv().await.unwrap();
        assert_eq!(n.method, method);
        assert_eq!(n.params["subscription_id"], "r");
    }
    peer.subscribe_reply(&req_a, "a").await;
    assert_eq!(
        a.await.unwrap().unwrap().next_event().await.unwrap(),
        json!({"n":0})
    );
}

#[tokio::test]
async fn explicitly_foreign_inner_sessions_cannot_fill_a_typed_queue() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let opening = subscribe(&client, "S");
    let req = peer.request("chat.subscribe").await;
    for before_reply in [true, false] {
        for n in 0..70 {
            let foreign = if n % 2 == 0 {
                json!({"session_id":"OTHER"})
            } else {
                json!({"payload":{"session_id":"OTHER"}})
            };
            peer.note("chat.event", "a", "S", json!({"event":foreign}))
                .await;
        }
        if before_reply {
            peer.note("chat.ready", "a", "S", json!({})).await;
            peer.subscribe_reply(&req, "a").await;
        }
    }
    let mut sub = opening.await.unwrap().unwrap();
    peer.event("a", "S", 42).await;
    assert_eq!(sub.next_event().await.unwrap(), json!({"n":42}));
}

#[tokio::test]
async fn byte_budget_limits_large_events_and_is_released_when_read() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let mut sub = peer.open(&client, "S", "a").await;
    let large = json!({"event":{"body":"z".repeat(600_000)}});
    for _ in 0..5 {
        peer.note("chat.event", "a", "S", large.clone()).await;
        assert_eq!(
            sub.next_event().await.unwrap()["body"]
                .as_str()
                .unwrap()
                .len(),
            600_000
        );
    }
    for _ in 0..4 {
        peer.note("chat.event", "a", "S", large.clone()).await;
    }
    peer.unsubscribe("a", "S").await;
    for _ in 0..3 {
        sub.next_event().await.unwrap();
    }
    assert!(matches!(
        sub.next_event().await,
        Err(ChatError::SlowConsumer)
    ));
}

#[tokio::test]
async fn early_overflow_interrupts_only_the_matching_open() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let first = subscribe(&client, "S");
    let req_a = peer.request("chat.subscribe").await;
    let second = subscribe(&client, "S");
    let req_b = peer.request("chat.subscribe").await;
    peer.note("chat.ready", "b", "S", json!({})).await;
    for n in 0..65 {
        peer.event("a", "S", n).await;
    }
    peer.event("b", "S", 200).await;
    peer.subscribe_reply(&req_a, "a").await;
    peer.subscribe_reply(&req_b, "b").await;
    assert!(matches!(first.await.unwrap(), Err(ChatError::SlowConsumer)));
    peer.unsubscribe("a", "S").await;
    let mut good = timeout(LIMIT, second).await.unwrap().unwrap().unwrap();
    assert_eq!(good.next_event().await.unwrap(), json!({"n": 200}));
    peer.status(&client).await;
}

#[tokio::test]
async fn unknown_id_flood_is_bounded_to_opens_in_the_matching_session() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let pending = subscribe(&client, "S");
    let req = peer.request("chat.subscribe").await;
    let other = subscribe(&client, "T");
    let req_t = peer.request("chat.subscribe").await;
    for n in 0..100 {
        peer.event(&format!("unknown-{n}"), "S", n).await;
    }
    peer.note("chat.ready", "t", "T", json!({})).await;
    peer.subscribe_reply(&req_t, "t").await;
    let _other = timeout(LIMIT, other).await.unwrap().unwrap().unwrap();
    peer.subscribe_reply(&req, "s").await;
    assert!(matches!(
        pending.await.unwrap(),
        Err(ChatError::SlowConsumer)
    ));
    peer.unsubscribe("s", "S").await;
    peer.status(&client).await;
}

#[tokio::test]
async fn timeout_before_reply_drains_late_id_and_retries_busy_cleanup() {
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            request_timeout: Duration::from_millis(120),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let (open, req) = tokio::join!(client.subscribe_chat("S"), peer.request("chat.subscribe"));
    assert!(matches!(open, Err(ChatError::Client(Error::Timeout))));
    peer.subscribe_reply(&req, "a").await;
    let cleanup = peer.request("chat.unsubscribe").await;
    peer.send(json!({"jsonrpc":"2.0","id":cleanup["id"],"error":{
        "code":-32000,"message":"peer capacity reached","data":{"kind":"busy"}
    }}))
    .await;
    peer.unsubscribe("a", "S").await;
    peer.status(&client).await;
}

#[tokio::test]
async fn cancellation_before_reply_before_ready_and_after_ready_reclaims_each_id() {
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            max_pending_requests: 1,
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    for (id, cancel_before_reply) in [("a", true), ("b", false)] {
        let open = subscribe(&client, "S");
        let req = peer.request("chat.subscribe").await;
        if !cancel_before_reply {
            peer.subscribe_reply(&req, id).await;
            timeout(LIMIT, async {
                while client.pending_count() != 0 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        open.abort();
        assert!(open.await.unwrap_err().is_cancelled());
        if cancel_before_reply {
            peer.subscribe_reply(&req, id).await;
        }
        peer.unsubscribe(id, "S").await;
        peer.status(&client).await;
    }
    let sub = peer.open(&client, "S", "c").await;
    let status = tokio::spawn({
        let client = client.clone();
        async move { client.status_get().await }
    });
    let pending = peer.request("status.get").await;
    // The ordinary request budget is full. Drop still has a cleanup slot.
    std::thread::spawn(move || drop(sub)).join().unwrap();
    peer.unsubscribe("c", "S").await;
    peer.reply(&pending, json!(true)).await;
    assert_eq!(status.await.unwrap().unwrap(), true);

    let sub = peer.open(&client, "S", "d").await;
    let task = tokio::spawn(sub.unsubscribe());
    let req = peer.request("chat.unsubscribe").await;
    assert_eq!(req["params"]["subscription_id"], "d");
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    peer.reply(
        &req,
        json!({"session_id":"S","main":false,"subscription_id":"d","unsubscribed":true}),
    )
    .await;
    peer.status(&client).await;
}

#[tokio::test]
async fn slow_reader_leaves_another_stream_raw_notifications_and_rpc_usable() {
    let (tx, mut raw) = mpsc::channel(1);
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            notification_tx: Some(tx),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let mut a = peer.open(&client, "S", "a").await;
    let mut b = peer.open(&client, "S", "b").await;
    for n in 0..65 {
        peer.event("a", "S", n).await;
    }
    peer.unsubscribe("a", "S").await;
    peer.event("b", "S", 88).await;
    peer.send(json!({"jsonrpc":"2.0","method":"transfer.ended","params":{"transfer":"p99"}}))
        .await;
    peer.status(&client).await;
    assert_eq!(raw.recv().await.unwrap().method, "transfer.ended");
    assert!(!client.notifications_interrupted());
    let (opened, ()) = tokio::join!(
        client.call("chat.subscribe", json!({"session_id":"OTHER"})),
        async {
            let req = peer.request("chat.subscribe").await;
            peer.subscribe_reply(&req, "raw").await;
        }
    );
    assert_eq!(opened.unwrap()["subscription_id"], "raw");
    peer.note("chat.ready", "raw", "OTHER", json!({})).await;
    assert_eq!(raw.recv().await.unwrap().params["subscription_id"], "raw");
    assert_eq!(b.next_event().await.unwrap(), json!({"n":88}));
    let mut count = 0;
    loop {
        match a.next_event().await {
            Ok(e) => {
                assert_eq!(e["n"], count);
                count += 1;
            }
            Err(ChatError::SlowConsumer) => break,
            other => panic!("unexpected end: {other:?}"),
        }
    }
    assert_eq!(count, 64);
    a.unsubscribe().await.unwrap();
    let (result, ()) = tokio::join!(b.unsubscribe(), peer.unsubscribe("b", "S"));
    result.unwrap();
}

async fn main_note(peer: &Peer, method: &str, id: &str, extra: Value) {
    let mut params = json!({"subscription_id":id,"session_id":null,"main":true});
    params
        .as_object_mut()
        .unwrap()
        .extend(extra.as_object().unwrap().clone());
    peer.send(json!({"jsonrpc":"2.0","method":method,"params":params}))
        .await;
}

fn subscribe_main(client: &Client) -> JoinHandle<Result<ChatSubscription, ChatError>> {
    let client = client.clone();
    tokio::spawn(async move { client.subscribe_chat_to(&MediaDestination::Main).await })
}

#[tokio::test]
async fn main_chat_send_requires_a_main_acknowledgement() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let invalid = MediaDestination::SideChat("not a session".into());
    assert!(matches!(
        client.send_chat_text_to(&invalid, "hi").await,
        Err(ChatSendError::NotSent(Error::Usage(_)))
    ));
    // The empty ID is the main chat's internal key; it must not reach the broker.
    let empty = MediaDestination::SideChat(String::new());
    assert!(matches!(
        client.subscribe_chat_to(&empty).await,
        Err(ChatError::Client(Error::Usage(_)))
    ));
    assert!(matches!(
        client.subscribe_chat("").await,
        Err(ChatError::Client(Error::Usage(_)))
    ));
    for (result, valid) in [
        (
            json!({"message_id":"U","session_id":"MAIN-1","reply_to_message_id":"U","is_thread":false}),
            true,
        ),
        (json!({"message_id":"U","session_id":"MAIN-1"}), false),
        (
            json!({"message_id":"U","session_id":"MAIN-1","is_thread":true}),
            false,
        ),
        (json!({"message_id":"U","is_thread":false}), false),
        (
            json!({"message_id":"U","session_id":"","is_thread":false}),
            false,
        ),
    ] {
        let to = MediaDestination::Main;
        let (ack, ()) = tokio::join!(client.send_chat_text_to(&to, "hé"), async {
            let req = peer.request("chat.send_text").await;
            assert_eq!(req["params"], json!({"main":true,"text":"hé"}));
            peer.reply(&req, result).await;
        });
        if valid {
            let ack = ack.unwrap();
            assert_eq!(
                (ack.message_id.as_str(), ack.session_id.as_str()),
                ("U", "MAIN-1")
            );
        } else {
            assert!(matches!(
                ack,
                Err(ChatSendError::OutcomeUnknown(ChatError::InvalidResponse(_)))
            ));
        }
    }
    peer.status(&client).await;
}

#[tokio::test]
async fn main_chat_subscription_delivers_main_events_and_releases_main() {
    let (peer, conn) = Peer::connect(OPS, Default::default()).await;
    let client = conn.client();
    let open = subscribe_main(&client);
    let req = peer.request("chat.subscribe").await;
    assert_eq!(req["params"], json!({"main":true}));
    // Readiness and an event naming the main chat's session can precede the reply.
    main_note(&peer, "chat.ready", "m", json!({})).await;
    let first = json!({"n":0,"session_id":"MAIN-1","payload":{"session_id":"MAIN-1"}});
    main_note(&peer, "chat.event", "m", json!({ "event": first })).await;
    peer.reply(
        &req,
        json!({"subscription_id":"m","session_id":null,"main":true}),
    )
    .await;
    let mut sub = timeout(LIMIT, open).await.unwrap().unwrap().unwrap();
    // A notice naming a side chat under the main stream's ID is not delivered.
    peer.event("m", "S", 1).await;
    main_note(&peer, "chat.event", "m", json!({"event":{"n":2}})).await;
    assert_eq!(sub.next_event().await.unwrap(), first);
    assert_eq!(sub.next_event().await.unwrap(), json!({"n":2}));
    let (released, ()) = tokio::join!(sub.unsubscribe(), async {
        let req = peer.request("chat.unsubscribe").await;
        assert_eq!(req["params"], json!({"subscription_id":"m"}));
        peer.reply(
            &req,
            json!({"subscription_id":"m","session_id":null,"main":true,"unsubscribed":true}),
        )
        .await;
    });
    released.unwrap();

    let open = subscribe_main(&client);
    let req = peer.request("chat.subscribe").await;
    peer.reply(
        &req,
        json!({"subscription_id":"x","session_id":"S","main":false}),
    )
    .await;
    assert!(matches!(
        timeout(LIMIT, open).await.unwrap().unwrap(),
        Err(ChatError::InvalidResponse(_))
    ));
    let req = peer.request("chat.unsubscribe").await;
    assert_eq!(req["params"], json!({"subscription_id":"x"}));
    peer.reply(
        &req,
        json!({"subscription_id":"x","session_id":null,"main":true,"unsubscribed":true}),
    )
    .await;
    peer.status(&client).await;
}

#[tokio::test]
async fn raw_and_typed_main_opens_deliver_only_owned_notices() {
    let (raw, mut rx) = mpsc::channel(3);
    let (peer, conn) = Peer::connect(
        OPS,
        ClientConfig {
            notification_tx: Some(raw),
            ..Default::default()
        },
    )
    .await;
    let client = conn.client();
    let typed = subscribe_main(&client);
    let req_t = peer.request("chat.subscribe").await;
    let raw_open = tokio::spawn({
        let client = client.clone();
        async move { client.call("chat.subscribe", json!({"main":true})).await }
    });
    let req_r = peer.request("chat.subscribe").await;
    for id in ["t", "r"] {
        main_note(&peer, "chat.ready", id, json!({})).await;
        main_note(&peer, "chat.event", id, json!({"event":{"n":0}})).await;
    }
    peer.reply(
        &req_r,
        json!({"subscription_id":"r","session_id":null,"main":true}),
    )
    .await;
    raw_open.await.unwrap().unwrap();
    main_note(&peer, "chat.event", "r", json!({"event":{"n":1}})).await;
    for method in ["chat.ready", "chat.event", "chat.event"] {
        let n = rx.recv().await.unwrap();
        assert_eq!(n.method, method);
        assert_eq!(n.params["subscription_id"], "r");
    }
    peer.reply(
        &req_t,
        json!({"subscription_id":"t","session_id":null,"main":true}),
    )
    .await;
    assert_eq!(
        typed.await.unwrap().unwrap().next_event().await.unwrap(),
        json!({"n":0})
    );
}
