//! Tracked turns over a socketpair, using the broker envelopes and the
//! message rows, self-parent deltas and statuses from the pinned SDK.

use std::os::unix::net::UnixStream;
use std::time::Duration;

use amused_sdk::wire::{recv_frame, send_frame};
use amused_sdk::{
    ChatError, ChatSendError, ChatTurn, ChatTurnError, Client, ClientConfig, Connection, Error,
    MediaDestination, MessageState, ReplyUpdates, Role, TurnEnd, TurnView,
};
use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

const GUARD: Duration = Duration::from_secs(5);
const OPERATIONS: &[&str] = &[
    "chat.lookup",
    "chat.subscribe",
    "chat.send_text",
    "chat.unsubscribe",
    "status.get",
];

struct Peer(AsyncFd<UnixStream>);

impl Peer {
    async fn connect() -> (Self, Connection) {
        Self::connect_with(ClientConfig::default(), OPERATIONS).await
    }

    async fn connect_with(config: ClientConfig, operations: &[&str]) -> (Self, Connection) {
        let (server, client) = UnixStream::pair().unwrap();
        server.set_nonblocking(true).unwrap();
        let peer = Self(AsyncFd::new(server).unwrap());
        let handshake = async {
            let hello = peer.request("hello").await;
            peer.result(
                &hello,
                json!({"version":1,"role":"client","grants":{
                    "operations":operations
                }}),
            )
            .await;
        };
        let (conn, ()) = tokio::join!(
            Connection::from_stream_with_config(client, Role::Client, None, config),
            handshake,
        );
        (peer, conn.unwrap())
    }

    async fn request(&self, method: &str) -> Value {
        let request = timeout(GUARD, recv_frame(&self.0))
            .await
            .unwrap_or_else(|_| panic!("timed out waiting for {method}"))
            .unwrap()
            .unwrap()
            .value;
        assert_eq!(request["method"], method);
        request
    }

    async fn frame(&self, frame: Value) {
        send_frame(&self.0, &frame, None, None).await.unwrap();
    }

    async fn result(&self, req: &Value, result: Value) {
        self.frame(json!({"jsonrpc":"2.0","id":req["id"],"result":result}))
            .await;
    }

    async fn lookup(&self, exists: bool) {
        let req = self.request("chat.lookup").await;
        assert_eq!(req["params"], json!({"session_id":"S1"}));
        self.result(
            &req,
            json!({"session_id":"S1","main":false,"exists":exists}),
        )
        .await;
    }

    async fn note(&self, method: &str, mut params: Value) {
        params["session_id"] = json!("S1");
        params["subscription_id"] = json!("sub-1");
        params["main"] = json!(false);
        self.frame(json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await;
    }

    async fn subscribe(&self) {
        let req = self.request("chat.subscribe").await;
        self.result(
            &req,
            json!({"session_id":"S1","main":false,"subscription_id":"sub-1"}),
        )
        .await;
        self.note("chat.ready", json!({})).await;
    }

    async fn send_request(&self) -> Value {
        let req = self.request("chat.send_text").await;
        assert_eq!(req["params"]["session_id"], "S1");
        assert_eq!(req["params"]["text"], "question");
        req
    }

    async fn ack(&self, req: &Value) {
        self.result(
            req,
            json!({"session_id":"S1","message_id":"U1","is_thread":true,
                                "reply_to_message_id":"alias"}),
        )
        .await;
    }

    async fn event(&self, name: &str, seq: u64, mut payload: Value) {
        if payload.get("session_id").is_none() {
            payload["session_id"] = json!("S1");
        }
        self.note(
            "chat.event",
            json!({"event":{"type":"event","event":name,"seq":seq,"payload":payload}}),
        )
        .await;
    }

    async fn unsubscribed(&self) {
        let req = self.request("chat.unsubscribe").await;
        assert_eq!(req["params"]["subscription_id"], "sub-1");
        self.result(
            &req,
            json!({"session_id":"S1","main":false,"subscription_id":"sub-1","unsubscribed":true}),
        )
        .await;
    }

    async fn main_note(&self, method: &str, mut params: Value) {
        params["session_id"] = Value::Null;
        params["subscription_id"] = json!("sub-m");
        params["main"] = json!(true);
        self.frame(json!({"jsonrpc":"2.0","method":method,"params":params}))
            .await;
    }

    async fn main_subscribe(&self) {
        let req = self.request("chat.subscribe").await;
        assert_eq!(req["params"], json!({"main":true}));
        self.result(
            &req,
            json!({"session_id":null,"main":true,"subscription_id":"sub-m"}),
        )
        .await;
        self.main_note("chat.ready", json!({})).await;
    }

    // Live main-chat events name the main chat's session only in the payload.
    async fn main_event(&self, name: &str, seq: u64, mut payload: Value) {
        if payload.get("session_id").is_none() {
            payload["session_id"] = json!("MAIN-1");
        }
        self.main_note(
            "chat.event",
            json!({"event":{"type":"event","event":name,"seq":seq,"payload":payload}}),
        )
        .await;
    }

    async fn main_unsubscribed(&self) {
        let req = self.request("chat.unsubscribe").await;
        assert_eq!(req["params"]["subscription_id"], "sub-m");
        self.result(
            &req,
            json!({"session_id":null,"main":true,"subscription_id":"sub-m","unsubscribed":true}),
        )
        .await;
    }

    // A second send still in the writer queue would arrive before the status call.
    async fn check_connection(&self, conn: &Connection) {
        let client = conn.client();
        let (status, ()) = tokio::join!(client.status_get(), async {
            let req = self.request("status.get").await;
            self.result(&req, json!("usable")).await;
        });
        assert_eq!(status.unwrap(), "usable");
    }
}

fn start(conn: &Connection, duration: Duration) -> JoinHandle<Result<ChatTurn, ChatTurnError>> {
    let client = conn.client();
    tokio::spawn(async move { client.send_chat_turn("S1", "question", duration).await })
}

#[tokio::test]
async fn existing_thread_routes_events_received_before_ack() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let send = peer.send_request().await;

    // Live numbering can be ahead of all persisted rows. Only our user
    // row opens the window for parentless events in this shared chat.
    peer.event("task.status", 99, json!({"status":"completed"}))
        .await;
    peer.event(
        "message.assistant",
        89,
        json!({"id":"old","parent_message_id":"other-user","content":"stale"}),
    )
    .await;
    peer.event("message.user", 90, json!({"id":"alias","role":"user"}))
        .await;
    peer.event(
        "delta.message_done",
        100,
        json!({"message_id":"old","display_text":"stale correction"}),
    )
    .await;
    peer.event("agent.status", 101, json!({"activity_code":"thinking"}))
        .await;
    peer.event("delta.message_start", 102, json!({"message_id":"A1"}))
        .await;
    let delta = json!({"message_id":"A1","parent_message_id":"A1","text":"Four"});
    peer.event("delta.text_append", 103, delta.clone()).await;
    peer.event("delta.text_append", 103, delta).await;
    peer.event(
        "delta.message_start",
        104,
        json!({"message_id":"foreign","parent_message_id":"elsewhere"}),
    )
    .await;
    peer.event(
        "message.assistant",
        91,
        json!({"id":"foreign","content":"foreign"}),
    )
    .await;
    peer.event("message.user", 92, json!({"id":"other-user"}))
        .await;
    peer.event("message.user", 90, json!({"id":"alias"})).await;
    peer.event(
        "message.assistant",
        93,
        json!({"id":"other-reply","content":"other"}),
    )
    .await;
    peer.event("task.status", 105, json!({"status":"completed"}))
        .await;
    peer.event(
        "delta.text_append",
        106,
        json!({"message_id":"A1","parent_message_id":"A1","text":"."}),
    )
    .await;
    peer.event("delta.message_done", 107, json!({"message_id":"A1"}))
        .await;
    peer.event(
        "message.assistant",
        94,
        json!({"message_id":"A2","reply_to_message_id":"A1",
        "display_text":"draft","display_text_ready":false}),
    )
    .await;
    peer.event(
        "task.status",
        108,
        json!({"status":"completed","reply_to_message_id":"U1"}),
    )
    .await;
    peer.event(
        "message.assistant",
        999,
        json!({"message_id":"A2","session_id":"wrong-chat","content":"wrong"}),
    )
    .await;
    peer.event(
        "message.assistant",
        95,
        json!({"message_id":"A2","content":"early final row"}),
    )
    .await;
    peer.event("message.assistant", 96, json!({"message_id":"A2","transcript":{"messages":[
        {"role":"assistant","id":"elsewhere","content":[{"type":"text","text":"unrelated"}]},
        {"role":"assistant","id":"A2","content":[{"type":"text","text":" Corrected\u{1b}"},{"type":"image"},{"type":"text","text":"row "}]}
    ]}})).await;
    peer.ack(&send).await;
    let turn = opening.await.unwrap().unwrap();
    assert_eq!(turn.ack.message_id, "U1");
    let reply = turn.wait().await.unwrap();
    assert_eq!(reply.text, "Four.\n\nCorrected\nrow");
    assert_eq!(reply.message_ids, ["A1", "A2"]);
    peer.unsubscribed().await;
}

#[tokio::test]
async fn overflow_before_ack_invalidates_a_complete_looking_prefix() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event(
        "message.assistant",
        1,
        json!({"id":"A","parent_message_id":"U1","content":"early"}),
    )
    .await;
    peer.event(
        "task.status",
        1,
        json!({"status":"completed","parent_message_id":"U1"}),
    )
    .await;
    for seq in 2..=70 {
        peer.event(
            "agent.status",
            seq,
            json!({"activity_code":"working","parent_message_id":"U1"}),
        )
        .await;
    }
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    assert_eq!(turn.ack.message_id, "U1");
    let updates = turn.updates();
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Chat(ChatError::SlowConsumer))
    ));
    assert!(matches!(
        updates.current().end,
        Some(TurnEnd::Interrupted(ChatError::SlowConsumer))
    ));
    peer.unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn existing_thread_requires_ready_before_sending() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    let req = peer.request("chat.subscribe").await;
    peer.result(
        &req,
        json!({"session_id":"S1","main":false,"subscription_id":"sub-1"}),
    )
    .await;
    peer.note(
        "chat.terminated",
        json!({"reason":"error","error_kind":"HttpStreamError","status":503}),
    )
    .await;
    assert!(matches!(
        opening.await.unwrap(),
        Err(ChatTurnError::Chat(ChatError::Terminated {
            status: Some(503),
            ..
        }))
    ));
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn fresh_ack_is_available_before_subscription_and_survives_failure() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    // Hold even the subscribe response until the caller has inspected the ACK.
    let turn = timeout(Duration::from_secs(1), opening)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(turn.ack.session_id, "S1");
    assert_eq!(turn.ack.message_id, "U1");
    let req = peer.request("chat.subscribe").await;
    peer.frame(
        json!({"jsonrpc":"2.0","id":req["id"],"error":{"code":-32000,"message":"stream failed"}}),
    )
    .await;
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Chat(ChatError::Client(Error::Rpc(_))))
    ));
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn fresh_missed_reply_expires_and_never_resends() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, Duration::from_millis(300));
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.subscribe().await;
    // The total deadline releases the stream even when the caller delays wait().
    peer.unsubscribed().await;
    assert_eq!(turn.ack.message_id, "U1");
    assert!(matches!(turn.wait().await, Err(ChatTurnError::Timeout)));
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn fresh_thread_accepts_parentless_replies_and_waits_for_running_tasks() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.subscribe().await;
    peer.event(
        "delta.text_append",
        1,
        json!({"message_id":"A","parent_message_id":"A","text":"interim"}),
    )
    .await;
    peer.event("delta.message_done", 2, json!({"message_id":"A"}))
        .await;
    peer.event(
        "task.status",
        3,
        json!({"task_id":"old-task","status":"completed"}),
    )
    .await;
    peer.event("task.status", 4, json!({"task_id":"t1","status":"running"}))
        .await;
    peer.event("task.status", 5, json!({"task_id":"t2","status":"running"}))
        .await;
    peer.event(
        "task.status",
        6,
        json!({"task_id":"t1","status":"completed"}),
    )
    .await;
    peer.event(
        "message.assistant",
        1,
        json!({"message_id":"A","display_text":"final"}),
    )
    .await;
    peer.event(
        "task.status",
        7,
        json!({"task_id":"t2","status":"completed"}),
    )
    .await;
    let reply = turn.wait().await.unwrap();
    assert_eq!(reply.text, "final");
    assert_eq!(reply.message_ids, ["A"]);
    peer.unsubscribed().await;
}

#[tokio::test]
async fn working_status_blocks_quiet_completion() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, Duration::from_secs(10));
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("agent.status", 1, json!({"activity_code":"working"}))
        .await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"A","content":"interim"}),
    )
    .await;
    peer.event(
        "task.status",
        2,
        json!({"parent_message_id":"foreign","status":"completed"}),
    )
    .await;
    sleep(Duration::from_millis(3200)).await;
    peer.event(
        "message.assistant",
        3,
        json!({"id":"A","display_text":"final"}),
    )
    .await;
    peer.event("task.status", 3, json!({"status":"completed"}))
        .await;
    assert_eq!(turn.wait().await.unwrap().text, "final");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn completed_text_settles_without_a_terminal_status() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, Duration::from_secs(10));
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.event(
        "message.assistant",
        1,
        json!({"id":"A","reply_to_message_id":"U1","content":"quiet"}),
    )
    .await;
    assert_eq!(turn.wait().await.unwrap().text, "quiet");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn send_deadline_reports_unknown_and_drains_late_ack() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, Duration::from_millis(300));
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    assert!(matches!(
        opening.await.unwrap(),
        Err(ChatTurnError::Send(ChatSendError::OutcomeUnknown(_)))
    ));
    peer.ack(&req).await;
    peer.unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn cancelling_wait_releases_subscription() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, Duration::from_secs(60));
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let wait = tokio::spawn(opening.await.unwrap().unwrap().wait());
    tokio::task::yield_now().await;
    wait.abort();
    assert!(wait.await.unwrap_err().is_cancelled());
    peer.unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn accumulated_delta_text_has_a_byte_limit() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.event(
        "delta.text_append",
        1,
        json!({"message_id":"A","parent_message_id":"U1","text":"é".repeat(32768)}),
    )
    .await;
    peer.event("delta.text_append", 2, json!({"message_id":"A","text":"!"}))
        .await;
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Limit("reply text bytes"))
    ));
    peer.unsubscribed().await;
}

#[tokio::test]
async fn saved_row_links_a_start_seen_before_our_user_row() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, Duration::from_secs(1));
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"A","reply_to_message_id":"U1","display_text":"answer"}),
    )
    .await;
    peer.event(
        "task.status",
        2,
        json!({"reply_to_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.ack(&req).await;
    let reply = opening.await.unwrap().unwrap().wait().await.unwrap();
    assert_eq!(reply.message_ids, ["A"]);
    assert_eq!(reply.text, "answer");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn linked_final_delta_supplies_the_reply_without_a_saved_row() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event(
        "delta.message_done",
        2,
        json!({"message_id":"A","reply_to_message_id":"U1","display_text":"answer"}),
    )
    .await;
    peer.event(
        "task.status",
        3,
        json!({"reply_to_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    assert_eq!(turn.ack.message_id, "U1");
    let reply = turn.wait().await.unwrap();
    assert_eq!(reply.message_ids, ["A"]);
    assert_eq!(reply.text, "answer");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn saved_row_links_an_unassigned_child_and_its_later_updates() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event("delta.message_start", 1, json!({"message_id":"child"}))
        .await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"child","parent_message_id":"child","text":"unassigned"}),
    )
    .await;
    peer.event(
        "message.assistant",
        1,
        json!({"id":"first","parent_message_id":"U1","content":"first"}),
    )
    .await;
    peer.event("message.assistant", 2, json!({"id":"child","parent_message_id":"first","content":"draft","display_text_ready":false})).await;
    peer.event("message.user", 3, json!({"id":"another-user"}))
        .await;
    peer.event(
        "message.assistant",
        4,
        json!({"id":"child","content":"final"}),
    )
    .await;
    peer.event(
        "task.status",
        3,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.ack(&req).await;
    let reply = opening.await.unwrap().unwrap().wait().await.unwrap();
    assert_eq!(reply.message_ids, ["first", "child"]);
    assert_eq!(reply.text, "first\n\nfinal");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn foreign_parentless_start_stays_foreign_after_our_anchor() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event("message.user", 1, json!({"id":"U-other"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A-other"}))
        .await;
    peer.event("message.user", 2, json!({"id":"U1"})).await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"A-other","parent_message_id":"A-other","text":"theirs"}),
    )
    .await;
    peer.event(
        "message.assistant",
        3,
        json!({"id":"A-other","parent_message_id":"A-other","content":"self-parent correction"}),
    )
    .await;
    peer.event(
        "message.assistant",
        4,
        json!({"id":"A-other","content":"theirs"}),
    )
    .await;
    peer.event(
        "message.assistant",
        5,
        json!({"id":"A-me","content":"mine"}),
    )
    .await;
    peer.event(
        "task.status",
        3,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.ack(&req).await;
    let reply = opening.await.unwrap().unwrap().wait().await.unwrap();
    assert_eq!(reply.message_ids, ["A-me"]);
    assert_eq!(reply.text, "mine");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn an_explicit_foreign_parent_prevents_later_reassignment() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event("delta.message_start", 1, json!({"message_id":"disputed"}))
        .await;
    peer.event(
        "message.assistant",
        1,
        json!({"id":"disputed","parent_message_id":"U-other","content":"theirs"}),
    )
    .await;
    peer.event("message.user", 2, json!({"id":"U1"})).await;
    peer.event(
        "message.assistant",
        3,
        json!({"id":"disputed","parent_message_id":"U1","content":"contradiction"}),
    )
    .await;
    peer.event(
        "message.assistant",
        4,
        json!({"id":"A","parent_message_id":"U1","content":"mine"}),
    )
    .await;
    peer.event(
        "delta.message_done",
        2,
        json!({"message_id":"disputed","parent_message_id":"U1","display_text":"contradiction"}),
    )
    .await;
    peer.event(
        "task.status",
        3,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.ack(&req).await;
    let reply = opening.await.unwrap().unwrap().wait().await.unwrap();
    assert_eq!(reply.message_ids, ["A"]);
    assert_eq!(reply.text, "mine");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn contradictory_parent_on_an_accepted_message_interrupts_the_turn() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event(
        "message.assistant",
        1,
        json!({"id":"A","parent_message_id":"U1","content":"first claim"}),
    )
    .await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"A","parent_message_id":"U-other","content":"second claim"}),
    )
    .await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let updates = turn.updates();
    let result = turn.wait().await;
    assert!(matches!(
        result,
        Err(ChatTurnError::Chat(ChatError::InvalidResponse(_)))
    ));
    // The final view retracts the provisional message before the failure.
    let view = updates.current();
    assert!(matches!(view.end, Some(TurnEnd::Failed(_))));
    assert_eq!(view.messages.len(), 1);
    assert_eq!(view.messages[0].state, MessageState::Retracted);
    assert_eq!(view.messages[0].text, "");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn saturated_foreign_history_still_accepts_explicit_links() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    for seq in 1..=257 {
        peer.event(
            "message.assistant",
            seq,
            json!({"id":format!("other-{seq}"),"parent_message_id":"U-other","content":"old"}),
        )
        .await;
        if seq % 16 == 0 {
            // Pace the reader and follower independently of socket buffering.
            peer.check_connection(&conn).await;
            tokio::task::yield_now().await;
        }
    }
    peer.event("message.user", 258, json!({"id":"U1"})).await;
    peer.event(
        "message.assistant",
        259,
        json!({"id":"other-1","content":"old correction"}),
    )
    .await;
    peer.event(
        "message.assistant",
        260,
        json!({"id":"other-257","content":"old correction"}),
    )
    .await;
    peer.event(
        "message.assistant",
        261,
        json!({"id":"A-me","parent_message_id":"U1","content":"mine"}),
    )
    .await;
    peer.event(
        "task.status",
        1,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    let reply = turn.wait().await.unwrap();
    assert_eq!(reply.message_ids, ["A-me"]);
    assert_eq!(reply.text, "mine");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn ready_then_terminated_before_open_resumes_does_not_send() {
    for reply_first in [true, false] {
        let (peer, conn) = Peer::connect().await;
        let client = conn.client();
        let mut opening = Box::pin(client.send_chat_turn("S1", "question", GUARD));
        tokio::select! {
            result = &mut opening => panic!("completed before lookup: {result:?}"),
            () = peer.lookup(true) => (),
        }
        let req = tokio::select! {
            result = &mut opening => panic!("completed before subscribe: {result:?}"),
            req = peer.request("chat.subscribe") => req,
        };
        let result = json!({"session_id":"S1","main":false,"subscription_id":"sub-1"});
        if reply_first {
            peer.result(&req, result.clone()).await;
        }
        peer.note("chat.ready", json!({})).await;
        peer.note("chat.terminated", json!({"reason":"closed"}))
            .await;
        if !reply_first {
            peer.result(&req, result).await;
        }
        // The reader has received all preceding frames when it delivers this reply.
        peer.check_connection(&conn).await;
        assert!(
            matches!(timeout(Duration::from_millis(500), opening).await.unwrap(),
            Err(ChatTurnError::Chat(ChatError::Terminated { reason, .. })) if reason == "closed")
        );
        peer.check_connection(&conn).await;
    }
}

#[tokio::test]
async fn thirty_four_pre_ack_events_survive_and_settle_without_a_persisted_row() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    for seq in 2..=31 {
        peer.event(
            "delta.text_append",
            seq,
            json!({"message_id":"A","parent_message_id":"A","text":"x"}),
        )
        .await;
    }
    peer.event("delta.message_done", 32, json!({"message_id":"A"}))
        .await;
    peer.event("task.status", 33, json!({"status":"completed"}))
        .await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut waiting = Box::pin(turn.wait());
    assert!(timeout(Duration::from_millis(25), &mut waiting)
        .await
        .is_err());
    let reply = waiting.await.unwrap();
    assert_eq!(reply.message_ids, ["A"]);
    assert_eq!(reply.text, "x".repeat(30));
    peer.unsubscribed().await;
}

#[tokio::test]
async fn post_ack_persisted_correction_supersedes_completed_delta() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.event(
        "delta.text_append",
        1,
        json!({"message_id":"A","parent_message_id":"U1","text":"draft"}),
    )
    .await;
    peer.event("delta.message_done", 2, json!({"message_id":"A"}))
        .await;
    peer.event(
        "task.status",
        3,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    sleep(Duration::from_millis(25)).await;
    peer.event(
        "message.assistant",
        1,
        json!({"message_id":"A","display_text":"corrected"}),
    )
    .await;
    let reply = timeout(Duration::from_secs(1), turn.wait())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(reply.text, "corrected");
    assert_eq!(reply.message_ids, ["A"]);
    peer.unsubscribed().await;
}

#[tokio::test]
async fn ordered_eof_preserves_only_already_complete_replies() {
    for (persisted, finished) in [(true, true), (true, false), (false, true)] {
        let (peer, conn) = Peer::connect().await;
        let opening = start(&conn, GUARD);
        peer.lookup(true).await;
        peer.subscribe().await;
        let req = peer.send_request().await;
        peer.event(
            "delta.text_append",
            1,
            json!({"message_id":"A","parent_message_id":"U1","text":"draft"}),
        )
        .await;
        if persisted {
            peer.event(
                "message.assistant",
                1,
                json!({"id":"A","display_text":"persisted"}),
            )
            .await;
        }
        peer.event(
            "delta.message_done",
            2,
            json!({"message_id":"A","display_text":"draft"}),
        )
        .await;
        if finished {
            peer.event(
                "task.status",
                3,
                json!({"status":"completed","parent_message_id":"U1"}),
            )
            .await;
        }
        peer.note("chat.terminated", json!({"reason":"closed"}))
            .await;
        peer.ack(&req).await;
        let turn = opening.await.unwrap().unwrap();
        assert_eq!(turn.ack.message_id, "U1");
        let result = timeout(Duration::from_millis(500), turn.wait())
            .await
            .unwrap();
        if persisted && finished {
            assert_eq!(result.unwrap().text, "persisted");
        } else {
            assert!(
                matches!(result, Err(ChatTurnError::Chat(ChatError::Terminated { reason, .. })) if reason == "closed")
            );
        }
        peer.check_connection(&conn).await;
    }
}

#[tokio::test]
async fn fresh_subscription_drains_a_complete_reply_that_ends_during_open() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let sub = peer.request("chat.subscribe").await;
    peer.note("chat.ready", json!({})).await;
    peer.event("message.assistant", 1, json!({"id":"A","content":"mine"}))
        .await;
    peer.event(
        "task.status",
        1,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.note("chat.terminated", json!({"reason":"closed"}))
        .await;
    peer.result(
        &sub,
        json!({"session_id":"S1","main":false,"subscription_id":"sub-1"}),
    )
    .await;
    let reply = turn.wait().await.unwrap();
    assert_eq!(reply.text, "mine");
    assert_eq!(reply.message_ids, ["A"]);
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn missing_grants_and_invalid_inputs_fail_before_lookup() {
    for denied in OPERATIONS
        .iter()
        .copied()
        .filter(|op| op.starts_with("chat."))
    {
        let allowed: Vec<_> = OPERATIONS
            .iter()
            .copied()
            .filter(|&op| op != denied)
            .collect();
        let (peer, conn) = Peer::connect_with(ClientConfig::default(), &allowed).await;
        let result = conn
            .client()
            .send_chat_turn("S1", "question", Duration::from_millis(500))
            .await;
        assert!(
            matches!(result, Err(ChatTurnError::Chat(ChatError::Client(Error::Denied { operation }))) if operation == denied)
        );
        peer.check_connection(&conn).await;
    }
    let (peer, conn) = Peer::connect().await;
    let oversized = "é".repeat(32 * 1024 + 1);
    for (session, text) in [("S1", " \t "), ("S1", oversized.as_str()), ("", "ok")] {
        let result = conn
            .client()
            .send_chat_turn(session, text, Duration::from_millis(500))
            .await;
        assert!(matches!(
            result,
            Err(ChatTurnError::Send(ChatSendError::NotSent(Error::Usage(_))))
        ));
    }
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn caller_deadline_covers_each_phase_even_when_rpc_default_is_shorter() {
    for exists in [true, false] {
        let config = ClientConfig {
            request_timeout: Duration::from_millis(80),
            ..Default::default()
        };
        let (peer, conn) = Peer::connect_with(config, OPERATIONS).await;
        let opening = start(&conn, GUARD);
        let lookup = peer.request("chat.lookup").await;
        sleep(Duration::from_millis(150)).await;
        peer.result(
            &lookup,
            json!({"session_id":"S1","main":false,"exists":exists}),
        )
        .await;
        let delayed_subscription = || async {
            let req = peer.request("chat.subscribe").await;
            peer.result(
                &req,
                json!({"session_id":"S1","main":false,"subscription_id":"sub-1"}),
            )
            .await;
            sleep(Duration::from_millis(150)).await;
            peer.note("chat.ready", json!({})).await;
        };
        if exists {
            delayed_subscription().await;
        }
        let send = peer.send_request().await;
        sleep(Duration::from_millis(150)).await;
        peer.ack(&send).await;
        let turn = opening.await.unwrap().unwrap();
        if !exists {
            delayed_subscription().await;
        }
        peer.event(
            "message.assistant",
            1,
            json!({"id":"A","parent_message_id":"U1","content":"reply"}),
        )
        .await;
        peer.event(
            "task.status",
            1,
            json!({"parent_message_id":"U1","status":"completed"}),
        )
        .await;
        assert_eq!(turn.wait().await.unwrap().text, "reply");
        peer.unsubscribed().await;
    }
}

// Leave the peer's receive socket undrained and fill the one-slot writer
// queue. Cancelling a blocked notification does not allocate a request ID.
async fn fill_writer(client: &Client) -> usize {
    let filler = "x".repeat(128 * 1024);
    for count in 0..64 {
        let queued = timeout(
            Duration::from_millis(25),
            client.notify("turn-test.fill", json!({"pad":&filler})),
        )
        .await;
        match queued {
            Ok(result) => result.unwrap(),
            Err(_) => return count,
        }
    }
    panic!("writer never blocked");
}

#[tokio::test]
async fn deadline_while_send_is_queued_for_admission_is_not_sent() {
    let config = ClientConfig {
        write_queue_capacity: 1,
        ..Default::default()
    };
    let (peer, conn) = Peer::connect_with(config, OPERATIONS).await;
    let client = conn.client();
    let opening = start(&conn, Duration::from_millis(500));
    let lookup = peer.request("chat.lookup").await;
    assert_eq!(lookup["id"], "p2");
    let count = fill_writer(&client).await;
    peer.result(
        &lookup,
        json!({"session_id":"S1","main":false,"exists":false}),
    )
    .await;
    assert!(matches!(
        opening.await.unwrap(),
        Err(ChatTurnError::Send(ChatSendError::NotSent(Error::Timeout)))
    ));
    assert_eq!(client.pending_count(), 0);
    for _ in 0..count {
        peer.request("turn-test.fill").await;
    }
    let (status, ()) = tokio::join!(client.status_get(), async {
        let req = peer.request("status.get").await;
        assert_eq!(req["id"], "p3");
        peer.result(&req, json!("usable")).await;
    });
    assert_eq!(status.unwrap(), "usable");
}

#[tokio::test]
async fn subscription_ending_while_send_waits_for_admission_prevents_send() {
    let config = ClientConfig {
        write_queue_capacity: 1,
        ..Default::default()
    };
    let (peer, conn) = Peer::connect_with(config, OPERATIONS).await;
    let client = conn.client();
    let barrier = tokio::spawn(async move { client.status_get().await });
    let status = peer.request("status.get").await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    let sub = peer.request("chat.subscribe").await;
    peer.result(
        &sub,
        json!({"session_id":"S1","main":false,"subscription_id":"sub-1"}),
    )
    .await;
    let count = fill_writer(&conn.client()).await;
    peer.note("chat.ready", json!({})).await;
    // Let send reach writer admission. The status reply confirms that the reader
    // has processed the termination before we make space for any queued send.
    sleep(Duration::from_millis(25)).await;
    peer.note("chat.terminated", json!({"reason":"closed"}))
        .await;
    peer.result(&status, json!("ended")).await;
    assert_eq!(barrier.await.unwrap().unwrap(), "ended");
    for _ in 0..count {
        peer.request("turn-test.fill").await;
    }
    assert!(
        matches!(timeout(Duration::from_secs(1), opening).await.unwrap().unwrap(),
        Err(ChatTurnError::Chat(ChatError::Terminated { reason, .. })) if reason == "closed")
    );
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn main_turn_skips_lookup_and_keeps_only_its_own_reply() {
    // The main chat needs no lookup grant.
    let operations = &[
        "chat.subscribe",
        "chat.send_text",
        "chat.unsubscribe",
        "status.get",
    ];
    let (peer, conn) = Peer::connect_with(ClientConfig::default(), operations).await;
    let client = conn.client();
    let opening = tokio::spawn(async move {
        client
            .start_chat_turn(&MediaDestination::Main, "question", GUARD)
            .await
    });
    peer.main_subscribe().await;
    let req = peer.request("chat.send_text").await;
    assert_eq!(req["params"], json!({"main":true,"text":"question"}));
    // Another sender's turn precedes ours.
    peer.main_event("message.user", 1, json!({"id":"U2"})).await;
    peer.main_event("delta.message_start", 1, json!({"message_id":"A2"}))
        .await;
    peer.main_event(
        "delta.text_append",
        2,
        json!({"message_id":"A2","parent_message_id":"A2","text":"theirs"}),
    )
    .await;
    peer.main_event("message.user", 2, json!({"id":"U1"})).await;
    peer.main_event("delta.message_start", 3, json!({"message_id":"A1"}))
        .await;
    peer.main_event(
        "delta.text_append",
        4,
        json!({"message_id":"A1","parent_message_id":"A1","text":"mi"}),
    )
    .await;
    // Another session on the main stream never joins the turn.
    for (seq, name) in [(5, "delta.message_start"), (6, "delta.text_append")] {
        peer.main_event(
            name,
            seq,
            json!({"message_id":"A-side","session_id":"S-other","text":"side"}),
        )
        .await;
    }
    // A third sender's message closes the anchor; its replies stay foreign.
    peer.main_event("message.user", 3, json!({"id":"U3"})).await;
    peer.main_event("delta.message_start", 7, json!({"message_id":"A3"}))
        .await;
    peer.main_event(
        "message.assistant",
        4,
        json!({"id":"A4","parent_message_id":"U3","content":"for U3"}),
    )
    .await;
    peer.main_event(
        "delta.text_append",
        8,
        json!({"message_id":"A1","parent_message_id":"A1","text":"ne"}),
    )
    .await;
    peer.main_event(
        "delta.message_done",
        9,
        json!({"message_id":"A1","display_text":"mine."}),
    )
    .await;
    peer.main_event(
        "message.assistant",
        5,
        json!({"id":"A1","display_text":"mine."}),
    )
    .await;
    peer.main_event(
        "task.status",
        10,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    peer.result(
        &req,
        json!({"session_id":"MAIN-1","message_id":"U1","is_thread":false,"reply_to_message_id":"U1"}),
    )
    .await;
    let turn = opening.await.unwrap().unwrap();
    assert_eq!(turn.ack.session_id, "MAIN-1");
    let reply = timeout(GUARD, turn.wait()).await.unwrap().unwrap();
    assert_eq!(reply.message_ids, ["A1"]);
    assert_eq!(reply.text, "mine.");
    peer.main_unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn main_turn_follows_the_live_event_shapes() {
    // Shapes captured from live Muse on 2026-11-30, with other text: a status
    // snapshot at subscription open, the ACK before our message row, empty
    // reply links, no saved row, and an unlinked terminal task status.
    let (peer, conn) = Peer::connect().await;
    let client = conn.client();
    let opening = tokio::spawn(async move {
        client
            .start_chat_turn(&MediaDestination::Main, "question", GUARD)
            .await
    });
    peer.main_subscribe().await;
    peer.main_event(
        "agent.status",
        1,
        json!({"activity_code":"online","is_thread":false}),
    )
    .await;
    peer.main_event(
        "task.status",
        2,
        json!({"status":"pending_init","task_id":"T"}),
    )
    .await;
    let req = peer.request("chat.send_text").await;
    for seq in [3, 4] {
        peer.main_event(
            "task.status",
            seq,
            json!({"status":"running","task_id":"T"}),
        )
        .await;
    }
    peer.result(
        &req,
        json!({"channel":"main","is_thread":false,"message_id":"U1",
               "reply_to_message_id":"U1","session_id":"MAIN-1"}),
    )
    .await;
    let turn = opening.await.unwrap().unwrap();
    peer.main_event(
        "message.user",
        90,
        json!({"role":"user","message_id":"U1","reply_to_message_id":""}),
    )
    .await;
    peer.main_event(
        "agent.status",
        5,
        json!({"activity_code":"working","message_id":"X"}),
    )
    .await;
    peer.main_event(
        "agent.status",
        6,
        json!({"activity_code":"responding","message_id":"X"}),
    )
    .await;
    let id = "assistant-msg-X";
    peer.main_event(
        "delta.message_start",
        7,
        json!({"message_id":id,"reply_to_message_id":"","seq":1}),
    )
    .await;
    for (seq, text) in [(8, "Tea is warm"), (9, ", and steadying.")] {
        peer.main_event(
            "delta.text_append",
            seq,
            json!({"message_id":id,"parent_message_id":id,"reply_to_message_id":"","text":text}),
        )
        .await;
    }
    peer.main_event(
        "agent.status",
        10,
        json!({"activity_code":"working","message_id":"X"}),
    )
    .await;
    peer.main_event("agent.status", 11, json!({"activity_code":"online"}))
        .await;
    peer.main_event(
        "delta.message_done",
        12,
        json!({"message_id":id,"reply_to_message_id":"","status":"completed",
               "transcript":{"messages":[{"id":id,"role":"assistant",
               "content":[{"type":"text","text":"Tea is warm, and steadying."}]}]}}),
    )
    .await;
    peer.main_event(
        "task.status",
        13,
        json!({"status":"completed","task_id":"T"}),
    )
    .await;
    let reply = timeout(GUARD, turn.wait()).await.unwrap().unwrap();
    assert_eq!(reply.text, "Tea is warm, and steadying.");
    assert_eq!(reply.message_ids, [id]);
    peer.main_unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn main_turn_refuses_a_thread_acknowledgement_without_resending() {
    let (peer, conn) = Peer::connect().await;
    let client = conn.client();
    let opening = tokio::spawn(async move {
        client
            .start_chat_turn(&MediaDestination::Main, "question", GUARD)
            .await
    });
    peer.main_subscribe().await;
    let req = peer.request("chat.send_text").await;
    peer.result(
        &req,
        json!({"session_id":"S1","message_id":"U1","is_thread":true}),
    )
    .await;
    assert!(matches!(
        opening.await.unwrap(),
        Err(ChatTurnError::Send(ChatSendError::OutcomeUnknown(
            ChatError::InvalidResponse(_)
        )))
    ));
    peer.main_unsubscribed().await;
    peer.check_connection(&conn).await;
}

async fn until(updates: &mut ReplyUpdates, done: impl Fn(&TurnView) -> bool) -> TurnView {
    timeout(GUARD, async {
        loop {
            let view = updates.changed().await.expect("view before the turn ended");
            if done(&view) {
                return view;
            }
        }
    })
    .await
    .expect("view deadline")
}

#[tokio::test]
async fn updates_show_a_paused_fragment_and_replace_it_in_place() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"A","parent_message_id":"A","text":"Hel"}),
    )
    .await;
    // The producer pauses here; the fragment is already visible.
    let view = until(&mut updates, |v| {
        v.messages.first().is_some_and(|m| m.text == "Hel")
    })
    .await;
    assert!(view.end.is_none());
    let partial = view.messages[0].clone();
    assert_eq!(partial.id, "A");
    assert_eq!(partial.state, MessageState::Streaming);
    // Only event order attributes the message so far.
    assert!(!partial.bound);
    peer.event(
        "delta.text_append",
        3,
        json!({"message_id":"A","parent_message_id":"A","text":"lo"}),
    )
    .await;
    peer.event("delta.message_done", 4, json!({"message_id":"A"}))
        .await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"A","parent_message_id":"U1","display_text":"Hello there."}),
    )
    .await;
    peer.event(
        "task.status",
        5,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(view.end, Some(TurnEnd::Completed)));
    assert_eq!(view.messages.len(), 1);
    let last = &view.messages[0];
    assert_eq!(last.id, "A");
    assert_eq!(last.text, "Hello there.");
    assert_eq!(last.state, MessageState::Final);
    assert!(last.bound);
    assert!(last.rev > partial.rev);
    assert!(updates.changed().await.is_none());
    let reply = turn.wait().await.unwrap();
    assert_eq!(reply.text, "Hello there.");
    assert_eq!(reply.message_ids, ["A"]);
    peer.unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn fresh_turn_updates_are_bound_and_take_the_done_transcript() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.subscribe().await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"A","parent_message_id":"A","text":"Blue"}),
    )
    .await;
    let view = until(&mut updates, |v| {
        v.messages.first().is_some_and(|m| m.text == "Blue")
    })
    .await;
    assert!(view.messages[0].bound);
    // Live Muse sends the full text in the done event's transcript.
    peer.event(
        "delta.message_done",
        3,
        json!({"message_id":"A","transcript":{"messages":[
            {"role":"assistant","id":"A","content":[{"type":"text","text":"Blue sky."}]}
        ]}}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(view.end, Some(TurnEnd::Completed)));
    assert_eq!(view.messages[0].text, "Blue sky.");
    assert_eq!(view.messages[0].state, MessageState::Done);
    assert_eq!(turn.wait().await.unwrap().text, "Blue sky.");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn interrupted_view_keeps_partial_text_and_the_ack() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"A","parent_message_id":"A","text":"part"}),
    )
    .await;
    until(&mut updates, |v| !v.messages.is_empty()).await;
    peer.note(
        "chat.terminated",
        json!({"reason":"error","error_kind":"HttpStreamError","status":502}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(
        view.end,
        Some(TurnEnd::Interrupted(ChatError::Terminated { ref reason, .. })) if reason == "error"
    ));
    assert_eq!(view.messages[0].text, "part");
    assert_eq!(turn.ack.message_id, "U1");
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Chat(ChatError::Terminated { .. }))
    ));
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn timed_out_views_flag_a_possible_first_send_gap_only_on_fresh_chats() {
    for exists in [false, true] {
        let (peer, conn) = Peer::connect().await;
        let opening = start(&conn, Duration::from_millis(300));
        peer.lookup(exists).await;
        if exists {
            peer.subscribe().await;
        }
        let req = peer.send_request().await;
        peer.ack(&req).await;
        let turn = opening.await.unwrap().unwrap();
        let mut updates = turn.updates();
        if !exists {
            peer.subscribe().await;
        }
        let view = until(&mut updates, |v| v.end.is_some()).await;
        assert!(
            matches!(view.end, Some(TurnEnd::TimedOut { gap_possible }) if gap_possible != exists)
        );
        assert!(matches!(turn.wait().await, Err(ChatTurnError::Timeout)));
        peer.unsubscribed().await;
        peer.check_connection(&conn).await;
    }
}

#[tokio::test]
async fn dropping_the_turn_closes_its_updates() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    drop(turn);
    assert!(timeout(GUARD, updates.changed()).await.unwrap().is_none());
    peer.unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn fresh_gap_text_is_withheld_until_a_full_replacement() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.subscribe().await;
    // The start and first fragment arrived before the subscription opened.
    peer.event(
        "delta.text_append",
        3,
        json!({"message_id":"A","parent_message_id":"A","text":" sky."}),
    )
    .await;
    let view = until(&mut updates, |v| !v.messages.is_empty()).await;
    assert_eq!(view.messages[0].state, MessageState::Withheld);
    assert_eq!(view.messages[0].text, "");
    peer.event(
        "delta.message_done",
        4,
        json!({"message_id":"A","display_text":"Blue sky."}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(view.end, Some(TurnEnd::Completed)));
    assert_eq!(view.messages[0].state, MessageState::Done);
    assert_eq!(view.messages[0].text, "Blue sky.");
    assert_eq!(turn.wait().await.unwrap().text, "Blue sky.");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn fresh_gap_text_without_a_replacement_ends_incomplete() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.subscribe().await;
    peer.event(
        "delta.text_append",
        3,
        json!({"message_id":"A","parent_message_id":"A","text":" sky."}),
    )
    .await;
    peer.event("delta.message_done", 4, json!({"message_id":"A"}))
        .await;
    // Previously the tail " sky." completed the turn as the whole reply.
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(view.end, Some(TurnEnd::Incomplete)));
    assert_eq!(view.messages[0].state, MessageState::Withheld);
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Chat(ChatError::InvalidResponse(_)))
    ));
    // The next request is the subscription's release, not a second send.
    peer.unsubscribed().await;
    peer.check_connection(&conn).await;
}

#[tokio::test]
async fn only_a_display_ready_replacement_releases_withheld_text() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.subscribe().await;
    peer.event(
        "delta.text_append",
        3,
        json!({"message_id":"A","parent_message_id":"A","text":" sky."}),
    )
    .await;
    // A draft row may hold partial text, and hidden text changes publish nothing.
    peer.event(
        "message.assistant",
        1,
        json!({"id":"A","content":"Blu","display_text_ready":false}),
    )
    .await;
    peer.event(
        "delta.text_append",
        4,
        json!({"message_id":"A","parent_message_id":"A","text":" more"}),
    )
    .await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"A","transcript":{"messages":[
            {"role":"assistant","id":"A","content":[{"type":"text","text":"Blue sky."}]}
        ]}}),
    )
    .await;
    peer.event(
        "task.status",
        5,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    let mut revs = Vec::new();
    let view = loop {
        let view = timeout(GUARD, updates.changed())
            .await
            .unwrap()
            .expect("final view");
        let message = &view.messages[0];
        if message.state == MessageState::Withheld {
            assert_eq!(message.text, "");
        }
        if view.end.is_some() {
            break view;
        }
        // Only message changes publish a view before the end; the final
        // view adds the result and repeats the last revision.
        revs.push(message.rev);
    };
    assert!(revs.windows(2).all(|w| w[0] < w[1]), "{revs:?}");
    assert!(matches!(view.end, Some(TurnEnd::Completed)));
    let message = &view.messages[0];
    assert_eq!(
        (message.rev, message.state, message.text.as_str()),
        (2, MessageState::Final, "Blue sky.")
    );
    assert_eq!(turn.wait().await.unwrap().text, "Blue sky.");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_draft_row_does_not_complete_withheld_gap_text() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let updates = turn.updates();
    peer.subscribe().await;
    peer.event(
        "delta.text_append",
        3,
        json!({"message_id":"A","parent_message_id":"A","text":" sky."}),
    )
    .await;
    peer.event(
        "message.assistant",
        1,
        json!({"id":"A","content":"Blu","display_text_ready":false}),
    )
    .await;
    peer.event("delta.message_done", 4, json!({"message_id":"A"}))
        .await;
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Chat(ChatError::InvalidResponse(_)))
    ));
    assert!(matches!(updates.current().end, Some(TurnEnd::Incomplete)));
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_link_to_an_unproven_message_does_not_prove_attribution() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"B","parent_message_id":"A","content":"child"}),
    )
    .await;
    let view = until(&mut updates, |v| v.messages.len() == 2).await;
    assert!(!view.messages[0].bound);
    assert!(!view.messages[1].bound);
    peer.event(
        "message.assistant",
        3,
        json!({"id":"A","parent_message_id":"U1","content":"parent"}),
    )
    .await;
    peer.event(
        "task.status",
        2,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(view.messages[0].bound);
    assert_eq!(turn.wait().await.unwrap().message_ids, ["A", "B"]);
    peer.unsubscribed().await;
}

#[tokio::test]
async fn retracting_a_message_also_retracts_replies_attributed_through_it() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    // Another sender closes the window; B joins only by naming A.
    peer.event("message.user", 2, json!({"id":"U-other"})).await;
    peer.event(
        "message.assistant",
        3,
        json!({"id":"B","parent_message_id":"A","content":"their child"}),
    )
    .await;
    until(&mut updates, |v| v.messages.len() == 2).await;
    peer.event(
        "message.assistant",
        4,
        json!({"id":"A","parent_message_id":"U-other","content":"theirs"}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(view.end, Some(TurnEnd::Failed(_))));
    for message in &view.messages {
        assert_eq!(
            (message.id.as_str(), message.state, message.text.as_str()),
            (message.id.as_str(), MessageState::Retracted, "")
        );
    }
    assert!(turn.wait().await.is_err());
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_status_naming_another_user_message_disproves_attribution() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"A","parent_message_id":"A","text":"theirs"}),
    )
    .await;
    peer.event(
        "task.status",
        3,
        json!({"message_id":"A","reply_to_message_id":"U2","status":"running"}),
    )
    .await;
    peer.event("delta.message_done", 4, json!({"message_id":"A"}))
        .await;
    peer.event(
        "task.status",
        5,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Chat(ChatError::InvalidResponse(_)))
    ));
    let view = updates.current();
    assert!(matches!(view.end, Some(TurnEnd::Failed(_))));
    assert_eq!(view.messages[0].state, MessageState::Retracted);
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_finished_turn_with_only_textless_gap_messages_is_incomplete() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(false).await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let updates = turn.updates();
    peer.subscribe().await;
    peer.event("delta.message_done", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "task.status",
        2,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    // Previously this waited for the deadline and timed out.
    let result = timeout(Duration::from_secs(4), turn.wait()).await.unwrap();
    assert!(matches!(
        result,
        Err(ChatTurnError::Chat(ChatError::InvalidResponse(_)))
    ));
    assert!(matches!(updates.current().end, Some(TurnEnd::Incomplete)));
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_rejected_append_leaves_the_published_text_unchanged() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    // Both appends wait for the ACK, so the follower handles them in one batch.
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event(
        "delta.text_append",
        2,
        json!({"message_id":"A","parent_message_id":"A","text":"good"}),
    )
    .await;
    peer.event(
        "delta.text_append",
        3,
        json!({"message_id":"A","parent_message_id":"A","text":"a".repeat(65536)}),
    )
    .await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let updates = turn.updates();
    assert!(matches!(
        turn.wait().await,
        Err(ChatTurnError::Limit("reply text bytes"))
    ));
    let view = updates.current();
    assert!(matches!(view.end, Some(TurnEnd::Failed(_))));
    assert_eq!(view.messages[0].text, "good");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_reply_proven_on_its_own_survives_its_first_parent() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event("message.user", 2, json!({"id":"U-other"})).await;
    peer.event(
        "message.assistant",
        3,
        json!({"id":"B","parent_message_id":"A","content":"draft"}),
    )
    .await;
    peer.event(
        "message.assistant",
        4,
        json!({"id":"B","parent_message_id":"U1","content":"mine"}),
    )
    .await;
    peer.event(
        "message.assistant",
        5,
        json!({"id":"A","parent_message_id":"U-other","content":"theirs"}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    assert!(matches!(view.end, Some(TurnEnd::Failed(_))));
    let states: Vec<_> = view
        .messages
        .iter()
        .map(|m| (m.id.as_str(), m.state))
        .collect();
    assert_eq!(
        states,
        [("A", MessageState::Retracted), ("B", MessageState::Final)]
    );
    assert!(turn.wait().await.is_err());
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_status_task_id_is_not_a_message_id() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    // An unrelated task whose ID happens to equal the assistant's ID.
    peer.event(
        "task.status",
        2,
        json!({"id":"A","task_id":"A","reply_to_message_id":"U-other","status":"running"}),
    )
    .await;
    peer.event(
        "message.assistant",
        2,
        json!({"id":"A","parent_message_id":"U1","content":"mine"}),
    )
    .await;
    peer.event(
        "task.status",
        3,
        json!({"parent_message_id":"U1","status":"completed"}),
    )
    .await;
    let reply = timeout(GUARD, turn.wait()).await.unwrap().unwrap();
    assert_eq!(reply.text, "mine");
    peer.unsubscribed().await;
}

#[tokio::test]
async fn a_status_linking_a_reply_to_our_message_proves_it_on_its_own() {
    let (peer, conn) = Peer::connect().await;
    let opening = start(&conn, GUARD);
    peer.lookup(true).await;
    peer.subscribe().await;
    let req = peer.send_request().await;
    peer.ack(&req).await;
    let turn = opening.await.unwrap().unwrap();
    let mut updates = turn.updates();
    peer.event("message.user", 1, json!({"id":"U1"})).await;
    peer.event("delta.message_start", 1, json!({"message_id":"A"}))
        .await;
    peer.event("message.user", 2, json!({"id":"U-other"})).await;
    peer.event(
        "message.assistant",
        3,
        json!({"id":"B","parent_message_id":"A","content":"mine"}),
    )
    .await;
    peer.event(
        "task.status",
        2,
        json!({"message_id":"B","reply_to_message_id":"U1","status":"running"}),
    )
    .await;
    peer.event(
        "message.assistant",
        4,
        json!({"id":"A","parent_message_id":"U-other","content":"theirs"}),
    )
    .await;
    let view = until(&mut updates, |v| v.end.is_some()).await;
    let states: Vec<_> = view
        .messages
        .iter()
        .map(|m| (m.id.as_str(), m.state))
        .collect();
    assert_eq!(
        states,
        [("A", MessageState::Retracted), ("B", MessageState::Final)]
    );
    // The status proved B, so the published view says so with a new revision.
    assert!(view.messages[1].bound);
    assert_eq!(view.messages[1].rev, 2);
    assert!(turn.wait().await.is_err());
    peer.unsubscribed().await;
}
