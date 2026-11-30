//! Typed operations on an explicitly named side chat or the main chat.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use thiserror::Error as ThisError;
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinHandle;

use crate::{Client, Error, MediaDestination, Notification, RpcError};

// The pinned MuseTurn can receive 64 events while its send awaits an ACK.
pub(crate) const EVENT_CAPACITY: usize = 64;
pub(crate) const BUFFER_BYTES: usize = 2 * 1024 * 1024;
pub(crate) const MAX_SUBSCRIPTIONS: usize = 32;

/// Checked acknowledgement from the broker's send operation. For the main
/// chat, `session_id` is the main chat's own session ID from Muse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChatAck {
    pub message_id: String,
    pub session_id: String,
    pub reply_to_message_id: Option<String>,
}

/// Operation failure or terminal condition on a chat stream.
#[derive(Debug, Clone, ThisError)]
pub enum ChatError {
    #[error(transparent)]
    Client(#[from] Error),
    #[error("invalid chat response: {0}")]
    InvalidResponse(&'static str),
    #[error("chat subscription ended: {reason}")]
    Terminated {
        reason: String,
        error_kind: Option<String>,
        status: Option<i64>,
    },
    #[error("chat subscription interrupted: slow consumer")]
    SlowConsumer,
}

/// Distinguishes local admission failure, peer refusal and a lost acknowledgement.
#[derive(Debug, Clone, ThisError)]
pub enum ChatSendError {
    #[error("chat send was not dispatched: {0}")]
    NotSent(#[source] Error),
    #[error("chat send was not dispatched: {0}")]
    SubscriptionEnded(#[source] ChatError),
    #[error("chat send refused: {0}")]
    Refused(#[source] RpcError),
    #[error("chat send outcome unknown: {0}")]
    OutcomeUnknown(#[source] ChatError),
}

impl ChatSendError {
    pub(crate) fn after_enqueue(error: Error) -> Self {
        if let Error::Rpc(rpc) = &error {
            let data = rpc.data.as_ref();
            let kind = data.and_then(|v| v["kind"].as_str());
            let status = data.and_then(|v| v["status"].as_i64());
            // The broker rejects invalid params, denied calls, a saturated peer,
            // and an unregistered session before invoking Muse. Only an upstream
            // 4xx establishes refusal after dispatch to Muse.
            if matches!(rpc.code, -32601 | -32602 | -32003)
                || (rpc.code == -32004 && kind == Some("unavailable"))
                || kind == Some("busy")
                || (matches!(kind, Some("rejected" | "upstream"))
                    && status.is_some_and(|n| (400..500).contains(&n)))
            {
                return Self::Refused(rpc.clone());
            }
        }
        Self::OutcomeUnknown(error.into())
    }
}

pub(crate) fn check_session(id: &str) -> Result<(), Error> {
    if !(1..=64).contains(&id.len()) || !id.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-')
    {
        return Err(Error::Usage("invalid side-chat session ID"));
    }
    Ok(())
}

/// Destination key for routing and validation: the side-chat ID, or an empty
/// string for the main chat. `check_session` rejects an empty ID, so a side
/// chat can never take the main chat's key.
pub(crate) const MAIN: &str = "";

pub(crate) fn destination_key(to: &MediaDestination) -> Result<&str, Error> {
    match to {
        MediaDestination::Main => Ok(MAIN),
        MediaDestination::SideChat(id) => check_session(id).map(|()| id.as_str()),
    }
}

pub(crate) fn destination_params(key: &str) -> Value {
    if key == MAIN {
        json!({"main": true})
    } else {
        json!({"session_id": key})
    }
}

/// The destination a broker reply or chat notification names.
pub(crate) fn named_destination(value: &Value) -> Option<&str> {
    match (&value["main"], &value["session_id"]) {
        (Value::Bool(true), Value::Null) => Some(MAIN),
        (Value::Bool(false), Value::String(id)) if !id.is_empty() => Some(id),
        _ => None,
    }
}

/// The destination a raw `chat.subscribe` request names, as the reader keys it.
pub(crate) fn requested_destination(params: &Value) -> Option<&str> {
    match (&params["session_id"], &params["main"]) {
        (Value::String(id), _) if !id.is_empty() => Some(id),
        (Value::Null, Value::Bool(true)) => Some(MAIN),
        _ => None,
    }
}

pub(crate) fn check_destination(result: &Value, key: &str) -> Result<(), ChatError> {
    if named_destination(result) == Some(key) {
        Ok(())
    } else {
        Err(ChatError::InvalidResponse("unexpected chat destination"))
    }
}

impl ChatAck {
    pub(crate) fn parse(value: Value, key: &str) -> Result<Self, ChatError> {
        let message_id = value["message_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or(ChatError::InvalidResponse(
                "missing acknowledgement message ID",
            ))?;
        let other = ChatError::InvalidResponse("acknowledgement is for another destination");
        // A side chat must be acknowledged as that thread. The main chat is
        // not a thread, and its session ID later scopes the turn's events.
        let session = if key == MAIN {
            match value["session_id"].as_str().filter(|s| !s.is_empty()) {
                Some(id) if value["is_thread"] == false => id,
                _ => return Err(other),
            }
        } else if value["session_id"] == key && value["is_thread"] == true {
            key
        } else {
            return Err(other);
        };
        let reply_to_message_id = value["reply_to_message_id"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        Ok(Self {
            message_id: message_id.to_owned(),
            session_id: session.to_owned(),
            reply_to_message_id,
        })
    }
}

/// A ready subscription on one connection. Events retain their upstream SDK
/// bodies and wire order. Drop schedules broker cleanup on the connection's
/// runtime, including if the caller drops the handle outside that runtime.
#[derive(Debug)]
pub struct ChatSubscription {
    events: mpsc::Receiver<(Value, OwnedSemaphorePermit)>,
    end: watch::Receiver<Option<ChatError>>,
    stop: Option<oneshot::Sender<()>>,
    cleanup: JoinHandle<Result<(), ChatError>>,
    timeout: std::time::Duration,
}

impl ChatSubscription {
    pub(crate) fn check_open(&self) -> Result<(), ChatError> {
        match self.end.borrow().as_ref() {
            Some(reason) => Err(reason.clone()),
            None => Ok(()),
        }
    }

    /// An ordered close preserves the prefix and rules out future events.
    /// A known gap invalidates a turn assembled from that prefix.
    pub(crate) fn buffered_events(&self) -> Result<(usize, Option<ChatError>), ChatError> {
        let end = self.end.borrow();
        if let Some(reason) = end.as_ref() {
            let ordered = match reason {
                ChatError::Client(Error::ConnectionClosed) => true,
                ChatError::Terminated {
                    reason, error_kind, ..
                } => {
                    matches!(reason.as_str(), "closed" | "cancelled")
                        || (reason == "error"
                            && matches!(
                                error_kind.as_deref(),
                                Some(
                                    "ConnectionError"
                                        | "ConnectionResetError"
                                        | "ConnectionAbortedError"
                                        | "BrokenPipeError"
                                        | "OSError"
                                )
                            ))
                }
                _ => false,
            };
            if !ordered {
                return Err(reason.clone());
            }
        }
        Ok((self.events.len(), end.clone()))
    }

    /// Drain buffered events, then return the terminal reason.
    pub async fn next_event(&mut self) -> Result<Value, ChatError> {
        self.events
            .recv()
            .await
            .map(|(event, _)| event)
            .ok_or_else(|| {
                self.end
                    .borrow()
                    .clone()
                    .unwrap_or(ChatError::Client(Error::ConnectionClosed))
            })
    }

    /// Release the subscription and wait for the broker's acknowledgement.
    /// A cancelled or timed-out wait still leaves cleanup running.
    pub async fn unsubscribe(mut self) -> Result<(), ChatError> {
        drop(self.stop.take());
        tokio::time::timeout(self.timeout, &mut self.cleanup)
            .await
            .map_err(|_| Error::Timeout)?
            .map_err(|_| Error::ConnectionClosed)?
    }
}

pub(crate) struct OpenedChat {
    pub stream: ChatSubscription,
    pub ready: oneshot::Receiver<Result<(), ChatError>>,
}

// Main-chat events name the main chat's session, which is unknown until a
// send is acknowledged. A turn on the main chat filters them after the ACK.
fn foreign_event(event: &Value, session: &str) -> bool {
    session != MAIN
        && [&event["payload"]["session_id"], &event["session_id"]]
            .into_iter()
            .filter_map(Value::as_str)
            .any(|id| !id.is_empty() && id != session)
}

// Charge strings and container entries, including non-text fields. The wire
// frame limit bounds recursion and the weight of a single parsed value.
pub(crate) fn json_weight(value: &Value) -> usize {
    size_of::<Value>()
        + match value {
            Value::String(s) => s.len(),
            Value::Array(items) => items.iter().map(json_weight).sum(),
            Value::Object(map) => map
                .iter()
                .map(|(k, v)| size_of::<String>() + k.len() + json_weight(v))
                .sum(),
            _ => 0,
        }
}

#[derive(Default)]
pub(crate) struct StagedNotes {
    notes: Vec<Arc<Notification>>,
    bytes: usize,
    lost: bool,
    pub terminated: bool,
}

impl StagedNotes {
    fn push(&mut self, note: &Arc<Notification>, bytes: usize) {
        if self.lost {
            return;
        }
        // Readiness and termination can bracket a full batch of SDK events.
        if self.notes.len() >= EVENT_CAPACITY + 2 || self.bytes + bytes > BUFFER_BYTES {
            self.notes.clear();
            self.lost = true;
            return;
        }
        self.notes.push(Arc::clone(note));
        self.bytes += bytes;
    }

    pub fn into_notices(self) -> Result<Vec<Arc<Notification>>, ChatError> {
        if self.lost {
            Err(ChatError::SlowConsumer)
        } else {
            Ok(self.notes)
        }
    }
}

#[derive(Default)]
struct Candidate {
    typed: StagedNotes,
    raw: StagedNotes,
}

#[derive(Default)]
struct OpeningSession {
    ids: HashMap<String, Candidate>,
    omitted: bool,
}

/// Only the reader touches this state. An unanswered open reserves room for
/// one candidate ID on its session. Replies establish which caller owns it.
#[derive(Default)]
pub(crate) struct ChatRouting {
    opening: HashMap<String, OpeningSession>,
    pub raw_ids: HashSet<String>,
}

impl ChatRouting {
    pub fn stage(
        &mut self,
        method: &str,
        params: &Value,
        session: &str,
        id: &str,
        typed: usize,
        raw: usize,
    ) -> bool {
        let deferred_raw = self
            .opening
            .get(session)
            .and_then(|s| s.ids.get(id))
            .is_some_and(|c| !c.raw.notes.is_empty() || c.raw.lost);
        let defer = typed > 0 || deferred_raw;
        let terminated = raw > 0 && method == "chat.terminated";
        if !defer && !terminated {
            return false;
        }
        let include_typed =
            typed > 0 && !(method == "chat.event" && foreign_event(&params["event"], session));
        if !include_typed && raw == 0 {
            return true;
        }
        let open = self.opening.entry(session.to_owned()).or_default();
        // Allow one unsolicited ID alongside all the unresolved opens.
        if !open.ids.contains_key(id) && open.ids.len() > (typed + raw).min(2 * MAX_SUBSCRIPTIONS) {
            open.omitted = true;
            return defer;
        }
        let candidate = open.ids.entry(id.to_owned()).or_default();
        candidate.raw.terminated |= terminated;
        if !defer {
            // A pure raw caller observes the original order, including
            // termination that races ahead of its successful open reply.
            return false;
        }
        let bytes = json_weight(params) + method.len();
        let note = Arc::new(Notification {
            method: method.to_owned(),
            params: params.clone(),
        });
        if include_typed {
            candidate.typed.push(&note, bytes);
        }
        if raw > 0 {
            candidate.raw.push(&note, bytes);
        }
        true
    }

    pub fn finish_open(
        &mut self,
        session: &str,
        id: Option<&str>,
        typed: bool,
        more: bool,
    ) -> StagedNotes {
        let Some(open) = self.opening.get_mut(session) else {
            return StagedNotes::default();
        };
        let notes = match id.and_then(|id| open.ids.remove(id)) {
            Some(c) if typed => c.typed,
            Some(c) => c.raw,
            None => StagedNotes {
                lost: open.omitted,
                ..Default::default()
            },
        };
        if !more {
            self.opening.remove(session);
        }
        notes
    }
}

// The reader owns response ordering. Keeping the open in the RPC pending map
// also lets a late reply reclaim the server ID after its caller has gone.
pub(crate) struct ChatOpen {
    pub session: String,
    permit: OwnedSemaphorePermit,
    tx: oneshot::Sender<Result<OpenedChat, ChatError>>,
}

impl ChatOpen {
    pub fn new(
        session: &str,
        permit: OwnedSemaphorePermit,
        tx: oneshot::Sender<Result<OpenedChat, ChatError>>,
    ) -> Self {
        Self {
            session: session.to_owned(),
            permit,
            tx,
        }
    }

    pub fn fail(self, err: Error) {
        let _ = self.tx.send(Err(err.into()));
    }

    pub fn accept(self, client: &Client, result: Value, notes: StagedNotes) {
        let _ = self.tx.send(bind_subscription(
            client,
            result,
            self.session,
            notes,
            self.permit,
        ));
    }
}

fn bind_subscription(
    client: &Client,
    result: Value,
    session: String,
    notes: StagedNotes,
    permit: OwnedSemaphorePermit,
) -> Result<OpenedChat, ChatError> {
    let id = result["subscription_id"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or(ChatError::InvalidResponse("missing subscription ID"))?
        .to_owned();
    let (events_tx, events) = mpsc::channel(EVENT_CAPACITY);
    let (end_tx, end) = watch::channel(None);
    let (ready_tx, ready) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let mut route = Route {
        session: session.clone(),
        events: Some(events_tx),
        bytes: Arc::new(Semaphore::new(BUFFER_BYTES)),
        end: end_tx,
        ready: Some(ready_tx),
    };
    // Bind before handing the stream to user code. The reader can
    // consume both the reply and subsequent events in one poll.
    let mut routes = client
        .chat_routes()
        .lock()
        .expect("chat routes mutex poisoned");
    if let Some(err) = client.connection_error() {
        return Err(err.into());
    }
    if routes.contains_key(&id) {
        return Err(ChatError::InvalidResponse("duplicate subscription ID"));
    }
    match check_destination(&result, &session).and_then(|()| notes.into_notices()) {
        Err(err) => route.finish(err),
        Ok(notes) => {
            for note in notes {
                route.deliver(&note.method, &note.params);
            }
        }
    }
    routes.insert(id.clone(), route);
    drop(routes);
    let cleanup = tokio::spawn(cleanup_subscription(
        client.clone(),
        id,
        session,
        stopped,
        end.clone(),
        permit,
    ));
    Ok(OpenedChat {
        stream: ChatSubscription {
            events,
            end,
            stop: Some(stop),
            cleanup,
            timeout: client.request_timeout(),
        },
        ready,
    })
}

pub(crate) type Routes = Mutex<HashMap<String, Route>>;

pub(crate) struct Route {
    pub session: String,
    events: Option<mpsc::Sender<(Value, OwnedSemaphorePermit)>>,
    bytes: Arc<Semaphore>,
    ready: Option<oneshot::Sender<Result<(), ChatError>>>,
    end: watch::Sender<Option<ChatError>>,
}

impl Route {
    pub fn finish(&mut self, err: ChatError) {
        if let Some(sender) = self.events.take() {
            self.end.send_replace(Some(err.clone()));
            if let Some(ready) = self.ready.take() {
                let _ = ready.send(Err(err));
            }
            drop(sender);
        }
    }

    pub fn deliver(&mut self, method: &str, params: &Value) {
        let Some(events) = self.events.as_ref() else {
            return;
        };
        match method {
            "chat.ready" => {
                if let Some(ready) = self.ready.take() {
                    let _ = ready.send(Ok(()));
                }
            }
            "chat.event" => match params.get("event") {
                Some(event) if event.is_object() => {
                    if foreign_event(event, &self.session) {
                        return;
                    }
                    let Ok(permit) =
                        Arc::clone(&self.bytes).try_acquire_many_owned(json_weight(event) as u32)
                    else {
                        self.finish(ChatError::SlowConsumer);
                        return;
                    };
                    if let Err(mpsc::error::TrySendError::Full(_)) =
                        events.try_send((event.clone(), permit))
                    {
                        self.finish(ChatError::SlowConsumer);
                    }
                }
                _ => self.finish(ChatError::InvalidResponse("missing SDK event object")),
            },
            "chat.terminated" => self.finish(match params["reason"].as_str() {
                Some(reason) => ChatError::Terminated {
                    reason: reason.to_owned(),
                    error_kind: params["error_kind"].as_str().map(str::to_owned),
                    status: params["status"].as_i64(),
                },
                None => ChatError::InvalidResponse("missing termination reason"),
            }),
            _ => unreachable!("only chat notifications enter this route"),
        }
    }
}

async fn cleanup_subscription(
    client: Client,
    id: String,
    session: String,
    stopped: oneshot::Receiver<()>,
    mut end: watch::Receiver<Option<ChatError>>,
    _permit: OwnedSemaphorePermit,
) -> Result<(), ChatError> {
    // One owner performs cleanup even when Drop, overflow and remote
    // termination race. The permit bounds live, opening and retiring streams.
    tokio::select! {
        _ = stopped => (),
        _ = end.wait_for(Option::is_some) => (),
    }
    let already_ended = matches!(
        &*end.borrow(),
        Some(ChatError::Terminated { .. } | ChatError::Client(_))
    );
    let result = if already_ended {
        Ok(())
    } else {
        client.release_chat(&id, &session).await
    };
    client
        .chat_routes()
        .lock()
        .expect("chat routes mutex poisoned")
        .remove(&id);
    result
}
