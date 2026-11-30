//! Duplex Unix-socket connection for AMuseD clients and providers.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::future::Future;
use std::net::Shutdown;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::path::Path;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::sync::mpsc::error::TrySendError;
use tokio::sync::{mpsc, oneshot, watch, Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::Instant;

use crate::chat::{
    self, ChatAck, ChatError, ChatOpen, ChatRouting, ChatSendError, ChatSubscription, Routes,
};
use crate::error::{Error, RpcError, WireError};
use crate::pipe::{PipeReader, PipeWriter};
use crate::rpc::{
    format_peer_id, parse_prefixed_id, HelloResult, InvokeRequest, JsonRpcMessage,
    MediaDestination, Notification, ProviderDescription, Role, TransferOpenParams,
    TransferOpenResult, PROTOCOL_VERSION,
};
use crate::transfer::{
    ManagedTransfer, TransferError, TransferProgress, TransferRoute, MAX_BYTE_COUNT, MAX_TRANSFERS,
};
use crate::wire::{self, PipeDirection, RawFrame, MAX_FRAME_LEN};

const MAX_PENDING_CALLS: usize = 64;
const MAX_CALLBACKS: usize = 64;

/// JSON-RPC error code the SDK returns when every callback slot is in use.
pub const BUSY_ERROR_CODE: i64 = -32000;
/// JSON-RPC error code for an internal callback failure: a handler panic or a
/// response that does not fit in one control frame.
pub const INTERNAL_ERROR_CODE: i64 = -32603;

/// Boxed `Send` future returned by `Provider` methods.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Provider callback interface served over the shared local connection.
pub trait Provider: Send + Sync + 'static {
    /// Return the current command catalog for `provider.describe`.
    fn describe(&self, client: Client) -> BoxFuture<'_, Result<ProviderDescription, RpcError>>;

    /// Execute one `provider.invoke` call. The handler may use `client` for
    /// nested outbound requests on the same connection.
    fn invoke(
        &self,
        request: InvokeRequest,
        client: Client,
    ) -> BoxFuture<'_, Result<Value, RpcError>>;
}

/// Configuration for a local AMuseD connection.
#[derive(Debug, Clone)]
pub struct ClientConfig {
    /// Deadline for writing a single control frame before invalidating the connection.
    pub write_timeout: Duration,
    /// Deadline for finishing a partial incoming frame after byte 0 arrives.
    /// Does not apply while idle between frames.
    pub partial_frame_timeout: Duration,
    /// Bounded queue capacity for outgoing control frames.
    pub write_queue_capacity: usize,
    /// Maximum number of in-flight caller requests. Each typed chat stream
    /// also reserves one slot for broker cleanup when this limit is reached.
    pub max_pending_requests: usize,
    /// Maximum number of concurrent incoming provider callback tasks (`describe`/`invoke`).
    /// A request beyond this limit gets a `BUSY_ERROR_CODE` reply.
    pub max_concurrent_callbacks: usize,
    /// Time allowed to enqueue and receive a reply for an RPC or raw transfer open.
    /// Also bounds cleanup after the first managed cancellation, abandonment or
    /// absolute deadline. Missing required replies then invalidate this connection.
    pub request_timeout: Duration,
    /// Optional channel receiving incoming raw notifications.
    /// Bound chat streams receive their own events. Managed transfers receive
    /// their own terminal receipts. Raw opens still deliver receipts here.
    ///
    /// For ordinary wire notifications the reader uses `try_send`. If the
    /// channel is full, it drops its sender. The receiver sees EOF after the
    /// buffered items, and [`Client::notifications_interrupted`] returns true.
    /// A raw chat open can release several pre-reply notices at once. Those
    /// notices and following traffic use a bounded FIFO while the receiver
    /// drains the batch. Overflow or a stalled delivery for `request_timeout`
    /// interrupts the raw stream. RPC traffic continues.
    /// Other clones of this sender keep the receiver open after interruption.
    pub notification_tx: Option<mpsc::Sender<Notification>>,
}

impl Default for ClientConfig {
    fn default() -> Self {
        Self {
            write_timeout: Duration::from_secs(10),
            partial_frame_timeout: wire::DEFAULT_PARTIAL_FRAME_TIMEOUT,
            write_queue_capacity: 64,
            max_pending_requests: MAX_PENDING_CALLS,
            max_concurrent_callbacks: MAX_CALLBACKS,
            request_timeout: Duration::from_secs(30),
            notification_tx: None,
        }
    }
}

/// Successfully opened transfer handle carrying its validated pipe FD.
#[derive(Debug)]
pub struct OpenedTransfer {
    pub id: String,
    pub direction: PipeDirection,
    pub fd: OwnedFd,
    pub raw_result: Value,
}

impl OpenedTransfer {
    /// Convert a read-direction transfer into an async `PipeReader`.
    pub fn into_pipe_reader(self) -> Result<PipeReader, Error> {
        if self.direction != PipeDirection::Read {
            return Err(Error::Wire(WireError::TransferMetadataMismatch(format!(
                "transfer {} opened for {:?}, not read",
                self.id, self.direction
            ))));
        }
        PipeReader::from_owned_fd(self.fd).map_err(Error::pipe_io)
    }

    /// Convert a write-direction transfer into an async `PipeWriter`.
    pub fn into_pipe_writer(self) -> Result<PipeWriter, Error> {
        if self.direction != PipeDirection::Write {
            return Err(Error::Wire(WireError::TransferMetadataMismatch(format!(
                "transfer {} opened for {:?}, not write",
                self.id, self.direction
            ))));
        }
        PipeWriter::from_owned_fd(self.fd).map_err(Error::pipe_io)
    }
}

/// Future resolving to an `OpenedTransfer` once the broker replies to a queued `transfer.open`.
///
/// If dropped before completion, the connection reader still drains the late reply
/// and closes its FD so no descriptor leaks.
pub struct PendingTransferOpen {
    id: String,
    response: BoxFuture<'static, Result<OpenedTransfer, Error>>,
}

impl PendingTransferOpen {
    /// The connection-scoped request and transfer ID (e.g. `"p2"`).
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl Future for PendingTransferOpen {
    type Output = Result<OpenedTransfer, Error>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.response.as_mut().poll(cx)
    }
}

/// One encoded control frame. Encoding and the size check happen before the
/// frame enters the queue, so the writer never starts a frame it cannot finish
/// for size reasons. The client never sends descriptors.
struct OutboundFrame {
    bytes: Vec<u8>,
}

struct ReservedRequest<'a> {
    method_json: Vec<u8>,
    params_json: Vec<u8>,
    permit: mpsc::Permit<'a, OutboundFrame>,
}

fn frame_too_large(len: usize) -> Error {
    Error::FrameTooLarge {
        len,
        limit: MAX_FRAME_LEN,
    }
}

fn encode_value(value: &Value) -> Result<Vec<u8>, Error> {
    wire::encode_frame(value).map_err(|err| match err {
        WireError::InvalidFrameLength(len) => frame_too_large(len),
        other => Error::Wire(other),
    })
}

/// Build a request frame from pre-serialized method and params, so the large
/// serialization happens outside the ID lock.
fn encode_request(id: &str, method_json: &[u8], params_json: &[u8]) -> Result<Vec<u8>, Error> {
    const HEAD: &[u8] = b"{\"jsonrpc\":\"2.0\",\"id\":\"";
    let len = HEAD.len()
        + id.len()
        + b"\",\"method\":".len()
        + method_json.len()
        + b",\"params\":".len()
        + params_json.len()
        + 1;
    if len > MAX_FRAME_LEN {
        return Err(frame_too_large(len));
    }
    let mut buf = Vec::with_capacity(4 + len);
    buf.extend_from_slice(&(len as u32).to_be_bytes());
    buf.extend_from_slice(HEAD);
    buf.extend_from_slice(id.as_bytes());
    buf.extend_from_slice(b"\",\"method\":");
    buf.extend_from_slice(method_json);
    buf.extend_from_slice(b",\"params\":");
    buf.extend_from_slice(params_json);
    buf.push(b'}');
    debug_assert_eq!(buf.len(), 4 + len);
    Ok(buf)
}

/// Encode a callback reply. A reply that does not fit in one frame becomes a
/// small internal error, so core always receives a bounded answer.
fn encode_reply(id: &str, reply: Value) -> Vec<u8> {
    match encode_value(&reply) {
        Ok(bytes) => bytes,
        Err(err) => {
            let len = match err {
                Error::FrameTooLarge { len, .. } => len,
                _ => 0,
            };
            let fallback = JsonRpcMessage::response_err_value(
                id,
                &RpcError::with_data(
                    INTERNAL_ERROR_CODE,
                    "callback response exceeds the control frame limit",
                    json!({"kind": "too_large", "bytes": len}),
                ),
            );
            encode_value(&fallback).expect("fallback reply fits in one frame")
        }
    }
}

type RpcReply = oneshot::Sender<Result<Value, Error>>;

enum PendingEntry {
    Rpc(RpcReply),
    RawChatOpen {
        session: String,
        tx: RpcReply,
    },
    RawChatClose {
        id: String,
        tx: RpcReply,
    },
    ChatSubscribe(ChatOpen),
    ChatUnsubscribe(oneshot::Sender<Result<Value, Error>>),
    TransferOpen {
        expected_direction: PipeDirection,
        raw: Option<oneshot::Sender<Result<OpenedTransfer, Error>>>,
    },
}

impl PendingEntry {
    fn open_session(&self) -> Option<&str> {
        match self {
            Self::ChatSubscribe(open) => Some(&open.session),
            Self::RawChatOpen { session, .. } => Some(session),
            _ => None,
        }
    }

    fn fail(self, err: Error) {
        match self {
            Self::Rpc(tx)
            | Self::ChatUnsubscribe(tx)
            | Self::RawChatOpen { tx, .. }
            | Self::RawChatClose { tx, .. } => {
                let _ = tx.send(Err(err));
            }
            Self::ChatSubscribe(open) => open.fail(err),
            Self::TransferOpen { raw: Some(tx), .. } => {
                let _ = tx.send(Err(err));
            }
            // The registered route revokes the managed pipe and publishes the failure.
            Self::TransferOpen { raw: None, .. } => {}
        }
    }
}

struct SharedState {
    hello: HelloResult,
    role: Role,
    last_id: Mutex<u64>,
    pending: Mutex<HashMap<String, PendingEntry>>,
    chat_routes: Routes,
    chat_slots: Arc<Semaphore>,
    transfers: Mutex<HashMap<String, TransferRoute>>,
    transfer_slots: Arc<Semaphore>,
    transfer_changed: Notify,
    max_pending_requests: usize,
    request_timeout: Duration,
    terminal_error: Mutex<Option<Error>>,
    writer_tx: mpsc::Sender<OutboundFrame>,
    notifications_interrupted: AtomicBool,
    notifications_dropped: AtomicU64,
}

impl SharedState {
    fn check_granted(&self, operation: &str) -> Result<(), Error> {
        if self.hello.operations.contains(operation) {
            Ok(())
        } else {
            Err(Error::Denied {
                operation: operation.to_owned(),
            })
        }
    }

    /// Queue a frame from the reader without waiting. A full queue means the
    /// peer is not draining replies, so the caller must close the connection.
    fn try_queue(&self, bytes: Vec<u8>) -> Result<(), Error> {
        self.writer_tx
            .try_send(OutboundFrame { bytes })
            .map_err(|err| match err {
                TrySendError::Full(_) => Error::Capacity,
                TrySendError::Closed(_) => self.terminal_or_closed(),
            })
    }

    fn terminal_or_closed(&self) -> Error {
        self.terminal_error
            .lock()
            .expect("terminal_error mutex poisoned")
            .clone()
            .unwrap_or(Error::ConnectionClosed)
    }

    fn record_error(&self, err: Error) -> Error {
        let mut guard = self
            .terminal_error
            .lock()
            .expect("terminal_error mutex poisoned");
        if let Some(existing) = guard.as_ref() {
            existing.clone()
        } else {
            *guard = Some(err.clone());
            err
        }
    }

    /// Return true if a typed stream owns this notification.
    fn route_chat(&self, routing: &mut ChatRouting, method: &str, params: &Value) -> bool {
        if !matches!(method, "chat.ready" | "chat.event" | "chat.terminated") {
            return false;
        }
        let Some(id) = params["subscription_id"].as_str() else {
            return false;
        };
        {
            let mut routes = self.chat_routes.lock().expect("chat routes mutex poisoned");
            if let Some(route) = routes.get_mut(id) {
                if chat::check_destination(params, &route.session).is_ok() {
                    route.deliver(method, params);
                }
                return true;
            }
        }
        if routing.raw_ids.contains(id) {
            if method == "chat.terminated" {
                routing.raw_ids.remove(id);
            }
            return false;
        }
        let Some(session) = chat::named_destination(params) else {
            return false;
        };
        let (typed, raw) = self.open_counts(session);
        routing.stage(method, params, session, id, typed, raw)
    }

    fn open_counts(&self, session: &str) -> (usize, usize) {
        let pending = self.pending.lock().expect("pending mutex poisoned");
        let mut typed = 0;
        let mut raw = 0;
        for entry in pending
            .values()
            .filter(|e| e.open_session() == Some(session))
        {
            if matches!(entry, PendingEntry::ChatSubscribe(_)) {
                typed += 1
            } else {
                raw += 1
            }
        }
        (typed, raw)
    }

    /// Drive all managed cancellations in the reader's select loop. Only four
    /// records and one writer reservation can exist, including under backpressure.
    async fn transfer_cleanup(&self) -> Error {
        loop {
            let changed = self.transfer_changed.notified();
            let now = Instant::now();
            let mut wake: Option<Instant> = None;
            let mut cancel = None;
            {
                let mut routes = self.transfers.lock().expect("transfers mutex poisoned");
                for (id, route) in routes.iter_mut() {
                    let start = route.cancel_started.unwrap_or(route.deadline);
                    let cutoff = start.checked_add(self.request_timeout).unwrap_or(start);
                    if now >= cutoff {
                        return Error::Timeout;
                    }
                    if now >= route.deadline {
                        route.request_cancel();
                    }
                    let next = if route.cancel_started.is_some() {
                        if !route.cancel_queued() && cancel.is_none() {
                            cancel = Some(id.clone());
                        }
                        cutoff
                    } else {
                        route.deadline
                    };
                    wake = Some(wake.map_or(next, |prior| prior.min(next)));
                }
            }
            tokio::select! {
                biased;
                _ = changed => (),
                _ = tokio::time::sleep_until(wake.unwrap_or(now)), if wake.is_some() => (),
                reserved = self.writer_tx.reserve(), if cancel.is_some() => {
                    let Ok(permit) = reserved else { return self.terminal_or_closed() };
                    let id = cancel.expect("selected cancellation");
                    let routes = self.transfers.lock().expect("transfers mutex poisoned");
                    if let Some(route) = routes.get(&id) {
                        let note = JsonRpcMessage::notification_value("transfer.cancel", json!({"transfer":id}));
                        let bytes = encode_value(&note).expect("bounded cancellation frame");
                        permit.send(OutboundFrame { bytes });
                        route.mark_cancel_queued();
                    }
                }
            }
        }
    }

    fn fail_all_pending(&self, err: &Error) {
        let drained: Vec<PendingEntry> = {
            let mut map = self.pending.lock().expect("pending mutex poisoned");
            map.drain().map(|(_, v)| v).collect()
        };
        for entry in drained {
            entry.fail(err.clone());
        }
        for (_, route) in self
            .transfers
            .lock()
            .expect("transfers mutex poisoned")
            .drain()
        {
            route.fail(err.clone());
        }
        for (_, mut route) in self
            .chat_routes
            .lock()
            .expect("chat routes mutex poisoned")
            .drain()
        {
            route.finish(err.clone().into());
        }
    }
}

/// Raw notifications normally go straight to the caller. Only a batch held
/// for subscription ID resolution needs a FIFO behind the caller's channel.
struct RawNotifications {
    sink: Option<mpsc::Sender<Notification>>,
    pending: VecDeque<(Arc<Notification>, usize)>,
    bytes: usize,
    replay_progress: Option<Instant>,
}

impl RawNotifications {
    fn new(sink: Option<mpsc::Sender<Notification>>) -> Self {
        Self {
            sink,
            pending: VecDeque::new(),
            bytes: 0,
            replay_progress: None,
        }
    }

    fn interrupt(&mut self, state: &SharedState, missed: usize) {
        if self.sink.is_some() {
            state
                .notifications_dropped
                .fetch_add((missed + self.pending.len()) as u64, Ordering::Relaxed);
            state
                .notifications_interrupted
                .store(true, Ordering::Release);
        }
        *self = Self::new(None);
    }

    fn push(&mut self, state: &SharedState, note: Notification) {
        if self.replay_progress.is_some() {
            self.stage(state, Arc::new(note));
        } else if let Some(tx) = self.sink.as_ref() {
            match tx.try_send(note) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => self.interrupt(state, 1),
                Err(TrySendError::Closed(_)) => self.sink = None,
            }
        } else if state.notifications_interrupted.load(Ordering::Acquire) {
            state.notifications_dropped.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn replay(&mut self, state: &SharedState, notes: Vec<Arc<Notification>>) {
        for note in notes {
            self.stage(state, note);
        }
    }

    fn stage(&mut self, state: &SharedState, note: Arc<Notification>) {
        if self.sink.is_none() {
            state.notifications_dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        // Budget for two full staged batches, including ready/end notices.
        // New wire traffic shares this bound while it waits behind a replay.
        let bytes = chat::json_weight(&note.params) + note.method.len();
        if self.pending.len() >= 2 * (chat::EVENT_CAPACITY + 2)
            || self.bytes + bytes > 2 * chat::BUFFER_BYTES
        {
            self.interrupt(state, 1);
            return;
        }
        if self.pending.is_empty() {
            self.replay_progress = Some(Instant::now());
        }
        self.bytes += bytes;
        self.pending.push_back((note, bytes));
    }

    async fn deliver_one(&mut self, state: &SharedState) {
        let tx = self.sink.as_ref().expect("replay has a receiver").clone();
        let elapsed = self.replay_progress.expect("replay is active").elapsed();
        let wait = state.request_timeout.saturating_sub(elapsed);
        match tokio::time::timeout(wait, tx.reserve_owned()).await {
            Ok(Ok(permit)) => {
                if let Some((note, bytes)) = self.pending.pop_front() {
                    self.bytes -= bytes;
                    permit.send(Arc::unwrap_or_clone(note));
                    self.replay_progress = Some(Instant::now());
                } else {
                    // The receiver has space after the tail of the replay.
                    // Ordinary notifications can use try_send again.
                    self.replay_progress = None;
                }
            }
            Ok(Err(_)) => {
                // The caller dropped its receiver.
                *self = Self::new(None);
            }
            Err(_) if self.pending.is_empty() => self.replay_progress = None,
            Err(_) => self.interrupt(state, 0),
        }
    }
}

/// Cloneable handle for issuing outbound JSON-RPC requests and opening transfers
/// over an established AMuseD connection.
#[derive(Clone)]
pub struct Client {
    state: Arc<SharedState>,
}

impl Client {
    pub(crate) fn chat_routes(&self) -> &Routes {
        &self.state.chat_routes
    }

    pub(crate) fn request_timeout(&self) -> Duration {
        self.state.request_timeout
    }

    pub(crate) fn connection_error(&self) -> Option<Error> {
        self.state
            .terminal_error
            .lock()
            .expect("terminal_error mutex poisoned")
            .clone()
    }

    fn default_chat_deadline(&self) -> Result<Instant, Error> {
        Instant::now()
            .checked_add(self.request_timeout())
            .ok_or(Error::Usage("request timeout is too large"))
    }

    fn check_chat_send(&self, text: &str) -> Result<(), Error> {
        self.state.check_granted("chat.send_text")?;
        if text.trim().is_empty() || text.len() > 64 * 1024 {
            return Err(Error::Usage("invalid chat text (empty or exceeds 64 KiB)"));
        }
        Ok(())
    }

    /// Check a turn before any request and return its destination key.
    /// Only a side chat needs `chat.lookup`.
    pub(crate) fn check_chat_turn<'a>(
        &self,
        to: &'a MediaDestination,
        text: &str,
    ) -> Result<&'a str, ChatError> {
        let key = chat::destination_key(to)?;
        self.check_chat_send(text)?;
        if key != chat::MAIN {
            self.state.check_granted("chat.lookup")?;
        }
        for operation in ["chat.subscribe", "chat.unsubscribe"] {
            self.state.check_granted(operation)?;
        }
        Ok(key)
    }

    /// Return whether the named side chat exists.
    pub async fn lookup_side_chat(&self, session: &str) -> Result<bool, ChatError> {
        self.lookup_side_chat_until(session, self.default_chat_deadline()?)
            .await
    }

    pub(crate) async fn lookup_side_chat_until(
        &self,
        session: &str,
        deadline: Instant,
    ) -> Result<bool, ChatError> {
        chat::check_session(session)?;
        self.state.check_granted("chat.lookup")?;
        if Instant::now() >= deadline {
            return Err(Error::Timeout.into());
        }
        let (tx, rx) = oneshot::channel();
        let value = tokio::time::timeout_at(deadline, async {
            let reserved = self
                .reserve_request("chat.lookup", &json!({"session_id":session}))
                .await?;
            self.enqueue_reserved(reserved, PendingEntry::Rpc(tx), Some(deadline), None)?;
            rx.await.map_err(|_| self.state.terminal_or_closed())?
        })
        .await
        .map_err(|_| Error::Timeout)??;
        chat::check_destination(&value, session)?;
        value["exists"]
            .as_bool()
            .ok_or(ChatError::InvalidResponse("missing boolean exists"))
    }

    /// Send once to a side chat. See [`Client::send_chat_text_to`].
    pub async fn send_chat_text(
        &self,
        session: &str,
        text: &str,
    ) -> Result<ChatAck, ChatSendError> {
        self.send_chat_text_to(&MediaDestination::SideChat(session.to_owned()), text)
            .await
    }

    /// Send once to the named destination. After enqueue, cancellation or a
    /// lost or invalid acknowledgement can leave the outcome unknown.
    pub async fn send_chat_text_to(
        &self,
        to: &MediaDestination,
        text: &str,
    ) -> Result<ChatAck, ChatSendError> {
        let key = chat::destination_key(to).map_err(ChatSendError::NotSent)?;
        let deadline = self
            .default_chat_deadline()
            .map_err(ChatSendError::NotSent)?;
        self.send_chat_text_until(key, text, deadline, None).await
    }

    /// `key` is a checked destination key from [`chat::destination_key`].
    pub(crate) async fn send_chat_text_until(
        &self,
        key: &str,
        text: &str,
        deadline: Instant,
        existing: Option<&ChatSubscription>,
    ) -> Result<ChatAck, ChatSendError> {
        self.check_chat_send(text).map_err(ChatSendError::NotSent)?;
        let mut params = chat::destination_params(key);
        params["text"] = Value::String(text.to_owned());
        let value = self
            .send_text_rpc_until(&params, deadline, existing)
            .await?;
        ChatAck::parse(value, key).map_err(ChatSendError::OutcomeUnknown)
    }

    pub(crate) async fn send_text_rpc_until(
        &self,
        params: &Value,
        deadline: Instant,
        existing: Option<&ChatSubscription>,
    ) -> Result<Value, ChatSendError> {
        let reserved =
            tokio::time::timeout_at(deadline, self.reserve_request("chat.send_text", params))
                .await
                .map_err(|_| ChatSendError::NotSent(Error::Timeout))?
                .map_err(ChatSendError::NotSent)?;
        let (tx, rx) = oneshot::channel();
        {
            // Serialize admission with the reader recording a terminal reason.
            // The caller can have waited for writer space since observing ready.
            let _route_guard = existing.map(|_| {
                self.chat_routes()
                    .lock()
                    .expect("chat routes mutex poisoned")
            });
            if let Some(stream) = existing {
                stream
                    .check_open()
                    .map_err(ChatSendError::SubscriptionEnded)?;
            }
            self.enqueue_reserved(reserved, PendingEntry::Rpc(tx), Some(deadline), None)
                .map_err(ChatSendError::NotSent)?;
        }
        tokio::time::timeout_at(deadline, rx)
            .await
            .map_err(|_| ChatSendError::after_enqueue(Error::Timeout))?
            .map_err(|_| ChatSendError::after_enqueue(self.state.terminal_or_closed()))?
            .map_err(ChatSendError::after_enqueue)
    }

    /// Subscribe to a side chat. See [`Client::subscribe_chat_to`].
    pub async fn subscribe_chat(&self, session: &str) -> Result<ChatSubscription, ChatError> {
        self.subscribe_chat_to(&MediaDestination::SideChat(session.to_owned()))
            .await
    }

    /// Open a bounded stream for one destination and await broker readiness.
    /// The request timeout includes enqueue, the reply and the ready notice.
    /// A connection admits up to 32 opening, active or retiring streams. Each
    /// stream buffers up to 64 events with a 2 MiB budget for JSON values.
    /// Overflow ends it with [`ChatError::SlowConsumer`].
    /// Both `chat.subscribe` and `chat.unsubscribe` must be granted.
    /// A main-chat stream delivers every event the broker forwards for it.
    pub async fn subscribe_chat_to(
        &self,
        to: &MediaDestination,
    ) -> Result<ChatSubscription, ChatError> {
        let key = chat::destination_key(to)?;
        let stream = self
            .subscribe_chat_until(key, self.default_chat_deadline()?)
            .await?;
        stream.check_open()?;
        Ok(stream)
    }

    /// `session` is a checked destination key from [`chat::destination_key`].
    pub(crate) async fn subscribe_chat_until(
        &self,
        session: &str,
        deadline: Instant,
    ) -> Result<ChatSubscription, ChatError> {
        if Instant::now() >= deadline {
            return Err(Error::Timeout.into());
        }
        self.state.check_granted("chat.subscribe")?;
        self.state.check_granted("chat.unsubscribe")?;
        let permit = Arc::clone(&self.state.chat_slots)
            .try_acquire_owned()
            .map_err(|_| Error::Capacity)?;
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout_at(deadline, async {
            let reserved = self
                .reserve_request("chat.subscribe", &chat::destination_params(session))
                .await?;
            let entry = PendingEntry::ChatSubscribe(ChatOpen::new(session, permit, tx));
            self.enqueue_reserved(reserved, entry, Some(deadline), None)?;
            let opened = rx.await.map_err(|_| self.state.terminal_or_closed())??;
            opened
                .ready
                .await
                .map_err(|_| self.state.terminal_or_closed())??;
            opened.stream.buffered_events()?;
            Ok(opened.stream)
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    pub(crate) async fn release_chat(&self, id: &str, session: &str) -> Result<(), ChatError> {
        let params = json!({"subscription_id": id});
        loop {
            let (tx, rx) = oneshot::channel();
            self.enqueue(
                "chat.unsubscribe",
                &params,
                PendingEntry::ChatUnsubscribe(tx),
            )
            .await?;
            match rx.await.map_err(|_| self.state.terminal_or_closed())? {
                Ok(result) => {
                    chat::check_destination(&result, session)?;
                    if result["unsubscribed"] != true || result["subscription_id"] != id {
                        return Err(ChatError::InvalidResponse(
                            "invalid unsubscribe acknowledgement",
                        ));
                    }
                    return Ok(());
                }
                Err(Error::Rpc(rpc))
                    if rpc.data.as_ref().is_some_and(|v| v["kind"] == "not_found") =>
                {
                    return Ok(())
                }
                // The broker refused to start its cleanup task. Wait before
                // retrying while retaining this subscription's cleanup slot.
                Err(Error::Rpc(rpc)) if rpc.data.as_ref().is_some_and(|v| v["kind"] == "busy") => {
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Err(err) => return Err(err.into()),
            }
        }
    }

    /// Current number of outbound request IDs awaiting responses, including
    /// timed-out or abandoned requests whose late replies have not arrived.
    pub fn pending_count(&self) -> usize {
        self.state
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .len()
    }

    /// The negotiated `hello` result.
    pub fn hello(&self) -> &HelloResult {
        &self.state.hello
    }

    /// Operations granted to this peer in `hello`.
    pub fn granted_operations(&self) -> &BTreeSet<String> {
        &self.state.hello.operations
    }

    /// True if `hello` granted `operation`.
    pub fn is_granted(&self, operation: &str) -> bool {
        self.state.hello.operations.contains(operation)
    }

    /// True after the SDK stopped delivering notifications because the
    /// optional receiver fell behind. RPC traffic is unaffected.
    pub fn notifications_interrupted(&self) -> bool {
        self.state.notifications_interrupted.load(Ordering::Acquire)
    }

    /// Number of notifications dropped because the receiver fell behind.
    pub fn notifications_dropped(&self) -> u64 {
        self.state.notifications_dropped.load(Ordering::Relaxed)
    }

    /// Issue a generic JSON-RPC 2.0 request and await its `result` within the
    /// configured `request_timeout`.
    ///
    /// `method` must be a granted operation. Use the typed transfer API for
    /// `transfer.open`, because its reply carries a descriptor.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
        self.call_with_timeout(method, params, self.state.request_timeout)
            .await
    }

    /// Like [`Client::call`] with an explicit enqueue-and-reply deadline.
    ///
    /// On timeout the request ID stays reserved and counts toward
    /// `max_pending_requests` until its late reply arrives or the connection
    /// closes. The reader drains and discards that late reply.
    pub async fn call_with_timeout(
        &self,
        method: &str,
        params: Value,
        timeout: Duration,
    ) -> Result<Value, Error> {
        if method == "transfer.open" {
            // A generic reply cannot own the descriptor. Its arrival would
            // invalidate the connection.
            return Err(Error::Usage("use start_transfer_open for transfer.open"));
        }
        self.state.check_granted(method)?;
        let (tx, rx) = oneshot::channel();
        tokio::time::timeout(timeout, async {
            let raw_open = (method == "chat.subscribe")
                .then(|| chat::requested_destination(&params))
                .flatten();
            let entry = match method {
                "chat.subscribe" if raw_open.is_some() => PendingEntry::RawChatOpen {
                    session: raw_open.unwrap().to_owned(),
                    tx,
                },
                "chat.unsubscribe" if params["subscription_id"].is_string() => {
                    PendingEntry::RawChatClose {
                        id: params["subscription_id"].as_str().unwrap().to_owned(),
                        tx,
                    }
                }
                _ => PendingEntry::Rpc(tx),
            };
            self.enqueue(method, &params, entry).await?;
            rx.await.map_err(|_| self.state.terminal_or_closed())?
        })
        .await
        .map_err(|_| Error::Timeout)?
    }

    /// Issue `status.get {}` and return the broker's status object.
    pub async fn status_get(&self) -> Result<Value, Error> {
        self.call("status.get", json!({})).await
    }

    /// Ask the broker to fetch this provider's complete description again.
    /// Completion means the notification was queued. Use `status.get` to
    /// observe publication to Muse.
    pub async fn commands_changed(&self) -> Result<(), Error> {
        if self.state.role != Role::Provider {
            return Err(Error::Usage(
                "commands_changed requires a provider connection",
            ));
        }
        self.notify("provider.commands_changed", json!({})).await
    }

    /// Send a JSON-RPC 2.0 notification (no response expected).
    ///
    /// An oversized notification fails locally with `Error::FrameTooLarge`
    /// and nothing is written.
    pub async fn notify(&self, method: &str, params: Value) -> Result<(), Error> {
        self.notify_until(method, params, None, None).await
    }

    /// Admit a managed transfer. Its absolute deadline covers open admission,
    /// pipe handoff, control notifications and the broker's terminal decision.
    /// Up to four managed opens, active transfers or outstanding cleanups can
    /// share a connection. The receipt is bound before the request is visible.
    pub async fn begin_transfer(
        &self,
        params: TransferOpenParams,
        deadline: Instant,
    ) -> Result<ManagedTransfer, TransferError> {
        self.reserve_transfer(params, deadline)?.begin().await
    }

    pub(crate) fn reserve_transfer(
        &self,
        params: TransferOpenParams,
        deadline: Instant,
    ) -> Result<ReservedTransfer, TransferError> {
        self.check_transfer(&params, deadline)?;
        let slot = self
            .state
            .transfer_slots
            .clone()
            .try_acquire_owned()
            .map_err(|_| TransferError::NotDispatched(Error::Capacity))?;
        Ok(ReservedTransfer {
            client: self.clone(),
            params,
            deadline,
            slot: Arc::new(slot),
        })
    }

    pub(crate) async fn wait_disconnected(&self) -> Error {
        self.state.writer_tx.closed().await;
        self.state.terminal_or_closed()
    }

    pub(crate) fn require_grant(&self, operation: &str) -> Result<(), TransferError> {
        self.state
            .check_granted(operation)
            .map_err(TransferError::NotDispatched)
    }

    fn check_transfer(
        &self,
        params: &TransferOpenParams,
        deadline: Instant,
    ) -> Result<(), TransferError> {
        if Instant::now() >= deadline {
            return Err(TransferError::NotDispatched(Error::Timeout));
        }
        self.require_grant(params.operation())?;
        if params
            .expected_bytes()
            .is_some_and(|n| n > params.byte_limit())
        {
            return Err(TransferError::NotDispatched(Error::Usage(
                "expected byte count exceeds operation limit",
            )));
        }
        if let Some(err) = self.connection_error() {
            return Err(TransferError::NotDispatched(err));
        }
        Ok(())
    }

    pub(crate) fn cancel_managed(&self, id: &str) {
        if let Some(route) = self
            .state
            .transfers
            .lock()
            .expect("transfers mutex poisoned")
            .get_mut(id)
        {
            route.request_cancel();
            self.state.transfer_changed.notify_one();
        }
    }

    pub(crate) async fn notify_until(
        &self,
        method: &str,
        params: Value,
        deadline: Option<Instant>,
        managed: Option<watch::Receiver<TransferProgress>>,
    ) -> Result<(), Error> {
        let confirmation = if method == "transfer.source_done" {
            params["transfer"]
                .as_str()
                .zip(params["bytes"].as_u64().filter(|n| *n <= MAX_BYTE_COUNT))
                .map(|(id, bytes)| {
                    // Keep the managed identity across a wait for capacity. A
                    // terminal can retire the route while this sender is parked.
                    let tracked = managed.or_else(|| {
                        self.state
                            .transfers
                            .lock()
                            .expect("transfers mutex poisoned")
                            .get(id)
                            .map(TransferRoute::observe)
                    });
                    (id.to_owned(), bytes, tracked)
                })
        } else {
            None
        };
        let bytes = encode_value(&JsonRpcMessage::notification_value(method, params))?;
        let reserve = self.state.writer_tx.reserve();
        let permit = match deadline {
            Some(deadline) => tokio::time::timeout_at(deadline, reserve).await,
            None => tokio::time::timeout(self.state.request_timeout, reserve).await,
        }
        .map_err(|_| Error::Timeout)?
        .map_err(|_| self.state.terminal_or_closed())?;
        let terminal = self
            .state
            .terminal_error
            .lock()
            .expect("terminal_error mutex poisoned");
        if let Some(err) = terminal.as_ref() {
            return Err(err.clone());
        }
        if deadline.is_some_and(|t| Instant::now() >= t) {
            return Err(Error::Timeout);
        }
        // Mark the possible media send at queue admission, including callers
        // using the raw notification API with a managed transfer ID.
        if let Some((id, count, tracked)) = confirmation {
            if let Some(route) = self
                .state
                .transfers
                .lock()
                .expect("transfers mutex poisoned")
                .get(&id)
            {
                return route.commit_source_done(count, || {
                    permit.send(OutboundFrame { bytes });
                });
            }
            if let Some(progress) = tracked {
                // The reader has removed this ID. Never enqueue past its terminal.
                return progress
                    .borrow()
                    .previous_source_done(count)
                    .unwrap_or(Ok(()));
            }
        }
        permit.send(OutboundFrame { bytes });
        Ok(())
    }

    /// Enqueue a `transfer.open` request in strict wire order and return a future
    /// that resolves when the broker replies (allowing concurrent/reverse-order opens).
    ///
    /// The request deadline covers enqueue and the open reply. A timeout does
    /// not cancel an admitted transfer. The reader drains any late descriptor.
    pub async fn start_transfer_open(
        &self,
        params: TransferOpenParams,
    ) -> Result<PendingTransferOpen, Error> {
        self.state.check_granted(params.operation())?;
        let expected_direction = params.expected_direction();
        let json_params = params.to_json_params();

        let (tx, rx) = oneshot::channel();
        let deadline = tokio::time::Instant::now()
            .checked_add(self.state.request_timeout)
            .ok_or(Error::Usage("request timeout is too large"))?;
        let id = tokio::time::timeout_at(
            deadline,
            self.enqueue(
                "transfer.open",
                &json_params,
                PendingEntry::TransferOpen {
                    expected_direction,
                    raw: Some(tx),
                },
            ),
        )
        .await
        .map_err(|_| Error::Timeout)??;

        let state = Arc::clone(&self.state);
        Ok(PendingTransferOpen {
            id,
            response: Box::pin(async move {
                tokio::time::timeout_at(deadline, rx)
                    .await
                    .map_err(|_| Error::Timeout)?
                    .map_err(|_| state.terminal_or_closed())?
            }),
        })
    }

    /// Convenience wrapper to enqueue and immediately await a single `transfer.open`.
    pub async fn open_transfer(&self, params: TransferOpenParams) -> Result<OpenedTransfer, Error> {
        self.start_transfer_open(params).await?.await
    }

    async fn enqueue(
        &self,
        method: &str,
        params: &Value,
        entry: PendingEntry,
    ) -> Result<String, Error> {
        let reserved = self.reserve_request(method, params).await?;
        self.enqueue_reserved(reserved, entry, None, None)
    }

    async fn reserve_request(
        &self,
        method: &str,
        params: &Value,
    ) -> Result<ReservedRequest<'_>, Error> {
        // Serialize outside the locks. Reject a frame that cannot fit even with
        // the shortest ID before waiting for queue capacity.
        let method_json = serde_json::to_vec(method)
            .map_err(|e| Error::Wire(WireError::InvalidJson(e.to_string())))?;
        let params_json = serde_json::to_vec(params)
            .map_err(|e| Error::Wire(WireError::InvalidJson(e.to_string())))?;
        encode_request("p1", &method_json, &params_json).map(drop)?;

        // Wait for capacity before creating a pending ID. From insertion through
        // enqueue there is no await at which caller cancellation can split them.
        let permit = self
            .state
            .writer_tx
            .reserve()
            .await
            .map_err(|_| self.state.terminal_or_closed())?;
        Ok(ReservedRequest {
            method_json,
            params_json,
            permit,
        })
    }

    fn enqueue_reserved(
        &self,
        reserved: ReservedRequest<'_>,
        entry: PendingEntry,
        deadline: Option<Instant>,
        transfer: Option<TransferRoute>,
    ) -> Result<String, Error> {
        let ReservedRequest {
            method_json,
            params_json,
            permit,
        } = reserved;
        let mut pending = self.state.pending.lock().expect("pending mutex poisoned");
        if let Some(err) = self
            .state
            .terminal_error
            .lock()
            .expect("terminal_error mutex poisoned")
            .clone()
        {
            return Err(err);
        }
        // A live subscription reserves capacity for its single cleanup RPC.
        // Saturated ordinary calls cannot strand its broker-side stream.
        if pending.len() >= self.state.max_pending_requests
            && !matches!(entry, PendingEntry::ChatUnsubscribe(_))
            && pending
                .values()
                .filter(|v| !matches!(v, PendingEntry::ChatUnsubscribe(_)))
                .count()
                >= self.state.max_pending_requests
        {
            return Err(Error::Capacity);
        }
        let mut last_id = self.state.last_id.lock().expect("last_id mutex poisoned");
        let next = last_id.checked_add(1).ok_or(Error::Capacity)?;
        let id = format_peer_id(next);
        // The exact size check consumes no ID on failure.
        let bytes = encode_request(&id, &method_json, &params_json)?;
        if deadline.is_some_and(|t| Instant::now() >= t) {
            return Err(Error::Timeout);
        }
        // Hold the route lock through enqueue. A concurrent cancellation scan
        // cannot queue the cancel ahead of its open.
        let mut routes = transfer.as_ref().map(|_| {
            self.state
                .transfers
                .lock()
                .expect("transfers mutex poisoned")
        });
        if let (Some(routes), Some(route)) = (&mut routes, transfer) {
            routes.insert(id.clone(), route);
        }
        *last_id = next;
        pending.insert(id.clone(), entry);
        permit.send(OutboundFrame { bytes });
        if routes.is_some() {
            self.state.transfer_changed.notify_one();
        }
        Ok(id)
    }
}

/// A local slot can cover staging before an open enters the writer queue.
pub(crate) struct ReservedTransfer {
    client: Client,
    pub(crate) params: TransferOpenParams,
    deadline: Instant,
    slot: Arc<OwnedSemaphorePermit>,
}

impl ReservedTransfer {
    pub(crate) fn retarget(&mut self, params: TransferOpenParams) -> Result<(), TransferError> {
        self.client.check_transfer(&params, self.deadline)?;
        self.params = params;
        Ok(())
    }

    pub(crate) fn slot(&self) -> Arc<OwnedSemaphorePermit> {
        self.slot.clone()
    }

    pub(crate) async fn begin(self) -> Result<ManagedTransfer, TransferError> {
        let Self {
            client,
            params,
            deadline,
            slot,
        } = self;
        if Instant::now() >= deadline {
            return Err(TransferError::NotDispatched(Error::Timeout));
        }
        let direction = params.expected_direction();
        let streaming_upload = params.operation() == "vm.upload";
        let params = params.to_json_params();
        let reserved =
            tokio::time::timeout_at(deadline, client.reserve_request("transfer.open", &params))
                .await
                .map_err(|_| TransferError::NotDispatched(Error::Timeout))?
                .map_err(TransferError::NotDispatched)?;
        let (route, progress) = TransferRoute::new(direction, streaming_upload, deadline, slot);
        let entry = PendingEntry::TransferOpen {
            expected_direction: direction,
            raw: None,
        };
        let id = client
            .enqueue_reserved(reserved, entry, Some(deadline), Some(route))
            .map_err(TransferError::NotDispatched)?;
        Ok(ManagedTransfer::new(
            id, client, direction, deadline, progress,
        ))
    }
}

/// Active connection owning the underlying Unix socket and background I/O tasks.
///
/// Call [`Connection::wait_closed`] to serve until the peer disconnects, or
/// [`Connection::close`] to shut down deterministically and wait for all socket
/// descriptors to close.
pub struct Connection {
    client: Client,
    sock: Option<Arc<AsyncFd<UnixStream>>>,
    shutdown_tx: watch::Sender<bool>,
    reader_handle: Option<JoinHandle<()>>,
    writer_handle: Option<JoinHandle<()>>,
}

impl Connection {
    /// Connect to `socket_path` and perform `hello` with the requested `role`.
    pub async fn connect(socket_path: impl AsRef<Path>, role: Role) -> Result<Self, Error> {
        Self::connect_with_config(socket_path, role, None, ClientConfig::default()).await
    }

    /// Connect to `socket_path` as a `Role::Provider` serving `provider`.
    pub async fn connect_provider<P: Provider>(
        socket_path: impl AsRef<Path>,
        provider: P,
    ) -> Result<Self, Error> {
        Self::connect_with_config(
            socket_path,
            Role::Provider,
            Some(Arc::new(provider)),
            ClientConfig::default(),
        )
        .await
    }

    /// Connect to `socket_path` with custom configuration and optional `Provider`.
    pub async fn connect_with_config(
        socket_path: impl AsRef<Path>,
        role: Role,
        provider: Option<Arc<dyn Provider>>,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        validate_config(role, provider.is_some(), &config)?;
        let stream = tokio::time::timeout(
            config.write_timeout,
            tokio::net::UnixStream::connect(socket_path),
        )
        .await
        .map_err(|_| WireError::WriteTimeout)?
        .map_err(WireError::from)?
        .into_std()
        .map_err(WireError::from)?;
        Self::from_stream_with_config(stream, role, provider, config).await
    }

    /// Wrap an already-connected non-blocking Unix stream and run the `hello` handshake.
    pub async fn from_stream_with_config(
        stream: UnixStream,
        role: Role,
        provider: Option<Arc<dyn Provider>>,
        config: ClientConfig,
    ) -> Result<Self, Error> {
        validate_config(role, provider.is_some(), &config)?;
        stream.set_nonblocking(true).map_err(WireError::from)?;
        let sock = Arc::new(AsyncFd::new(stream).map_err(WireError::from)?);
        let (writer_tx, writer_rx) = mpsc::channel::<OutboundFrame>(config.write_queue_capacity);
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        let hello_request = JsonRpcMessage::request_value(
            "p1",
            "hello",
            json!({"version": PROTOCOL_VERSION, "role": role}),
        );
        wire::send_frame(&sock, &hello_request, None, Some(config.write_timeout)).await?;
        let raw = tokio::time::timeout(
            config.write_timeout,
            wire::recv_frame_with_timeout(&sock, Some(config.partial_frame_timeout)),
        )
        .await
        .map_err(|_| WireError::ReadTimeout)??
        .ok_or(Error::ConnectionClosed)?;
        if raw.fd.is_some() {
            return Err(WireError::UnexpectedFd.into());
        }
        let hello = match JsonRpcMessage::from_value(raw.value)? {
            JsonRpcMessage::ResponseOk { id, result } if id == "p1" => {
                HelloResult::from_value(result)?
            }
            JsonRpcMessage::ResponseErr { id, error } if id == "p1" => return Err(error.into()),
            _ => {
                return Err(WireError::MalformedJsonRpc("expected hello response p1".into()).into())
            }
        };
        if hello.role != Some(role) {
            return Err(WireError::MalformedJsonRpc("unexpected hello role".into()).into());
        }

        let state = Arc::new(SharedState {
            hello,
            role,
            last_id: Mutex::new(1),
            pending: Mutex::new(HashMap::new()),
            chat_routes: Mutex::new(HashMap::new()),
            chat_slots: Arc::new(Semaphore::new(chat::MAX_SUBSCRIPTIONS)),
            transfers: Mutex::new(HashMap::new()),
            transfer_slots: Arc::new(Semaphore::new(MAX_TRANSFERS)),
            transfer_changed: Notify::new(),
            max_pending_requests: config.max_pending_requests,
            request_timeout: config.request_timeout,
            terminal_error: Mutex::new(None),
            writer_tx,
            notifications_interrupted: AtomicBool::new(false),
            notifications_dropped: AtomicU64::new(0),
        });
        let client = Client {
            state: Arc::clone(&state),
        };

        let writer_handle = tokio::spawn(run_writer(
            Arc::clone(&sock),
            Arc::clone(&state),
            writer_rx,
            shutdown_rx.clone(),
            config.write_timeout,
        ));
        let reader_handle = tokio::spawn(run_reader(
            Arc::clone(&sock),
            Arc::clone(&state),
            client.clone(),
            provider,
            config.notification_tx,
            config.max_concurrent_callbacks,
            config.partial_frame_timeout,
            shutdown_tx.clone(),
        ));

        Ok(Self {
            client,
            sock: Some(sock),
            shutdown_tx,
            reader_handle: Some(reader_handle),
            writer_handle: Some(writer_handle),
        })
    }

    /// Return a cloneable handle for outbound calls on this connection.
    pub fn client(&self) -> Client {
        self.client.clone()
    }

    /// Return the negotiated `hello` result.
    pub fn hello_result(&self) -> &HelloResult {
        &self.client.state.hello
    }

    /// Wait for the connection to terminate and ensure all background tasks and
    /// socket FDs are closed before returning.
    ///
    /// Returns `Ok(())` on clean peer EOF at a frame boundary, or `Err(err)` if a
    /// wire/protocol/write failure terminated the connection.
    pub async fn wait_closed(mut self) -> Result<(), Error> {
        if let Some(reader) = self.reader_handle.take() {
            let _ = reader.await;
        }
        let _ = self.shutdown_tx.send(true);
        if let Some(sock) = self.sock.take() {
            let _ = sock.get_ref().shutdown(Shutdown::Both);
            drop(sock);
        }
        if let Some(writer) = self.writer_handle.take() {
            let _ = writer.await;
        }
        let err = self
            .client
            .state
            .terminal_error
            .lock()
            .expect("terminal_error mutex poisoned")
            .clone();
        match err {
            None | Some(Error::ConnectionClosed) => Ok(()),
            Some(e) => Err(e),
        }
    }

    /// Actively close the connection and await full cleanup of background tasks
    /// and the underlying socket descriptor.
    pub async fn close(mut self) {
        let _ = self.shutdown_tx.send(true);
        if let Some(sock) = self.sock.take() {
            let _ = sock.get_ref().shutdown(Shutdown::Both);
            drop(sock);
        }
        if let Some(reader) = self.reader_handle.take() {
            let _ = reader.await;
        }
        if let Some(writer) = self.writer_handle.take() {
            let _ = writer.await;
        }
    }
}

impl Drop for Connection {
    fn drop(&mut self) {
        let err = self.client.state.record_error(Error::ConnectionClosed);
        self.client.state.fail_all_pending(&err);
        let _ = self.shutdown_tx.send(true);
        if let Some(sock) = self.sock.take() {
            let _ = sock.get_ref().shutdown(Shutdown::Both);
        }
        if let Some(reader) = self.reader_handle.take() {
            reader.abort();
        }
        if let Some(writer) = self.writer_handle.take() {
            writer.abort();
        }
    }
}

fn validate_config(role: Role, has_provider: bool, config: &ClientConfig) -> Result<(), Error> {
    if config.write_queue_capacity == 0
        || config.max_pending_requests == 0
        || config.max_concurrent_callbacks == 0
    {
        return Err(Error::Capacity);
    }
    if config.request_timeout.is_zero() {
        return Err(Error::Usage("request_timeout must be positive"));
    }
    // Provider without a handler stays valid: it answers callbacks with -32601.
    if role == Role::Client && has_provider {
        return Err(Error::Usage("client role cannot serve provider callbacks"));
    }
    Ok(())
}

async fn run_writer(
    sock: Arc<AsyncFd<UnixStream>>,
    state: Arc<SharedState>,
    mut writer_rx: mpsc::Receiver<OutboundFrame>,
    mut shutdown_rx: watch::Receiver<bool>,
    write_timeout: Duration,
) {
    loop {
        let next = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            item = writer_rx.recv() => item,
        };
        let Some(frame) = next else {
            break;
        };
        let sent = tokio::time::timeout(
            write_timeout,
            wire::send_raw_frame(&sock, &frame.bytes, None),
        )
        .await
        .unwrap_or(Err(WireError::WriteTimeout));
        if let Err(wire_err) = sent {
            if !*shutdown_rx.borrow() {
                let err = state.record_error(Error::Wire(wire_err));
                let _ = sock.get_ref().shutdown(Shutdown::Both);
                state.fail_all_pending(&err);
            }
            break;
        }
    }
    // Release queued frames and wake blocked senders.
    writer_rx.close();
    while let Some(_frame) = writer_rx.recv().await {}
}

#[allow(clippy::too_many_arguments)]
async fn run_reader(
    sock: Arc<AsyncFd<UnixStream>>,
    state: Arc<SharedState>,
    client: Client,
    provider: Option<Arc<dyn Provider>>,
    notification_tx: Option<mpsc::Sender<Notification>>,
    max_concurrent_callbacks: usize,
    partial_frame_timeout: Duration,
    shutdown_tx: watch::Sender<bool>,
) {
    let mut shutdown_rx = shutdown_tx.subscribe();
    let mut last_core_id: u64 = 0;
    let mut chat_routing = ChatRouting::default();
    let mut raw_notes = RawNotifications::new(notification_tx);
    let mut handlers: JoinSet<()> = JoinSet::new();

    let cleanup = state.transfer_cleanup();
    tokio::pin!(cleanup);
    'reader: while !*shutdown_rx.borrow_and_update() {
        // Reap any completed handler tasks to prevent unbounded JoinSet growth.
        while handlers.try_join_next().is_some() {}

        // A reserve becoming ready must not cancel a partially read frame.
        let incoming = wire::recv_frame_with_timeout(&sock, Some(partial_frame_timeout));
        tokio::pin!(incoming);
        let read_res = loop {
            tokio::select! {
                biased;
                _ = shutdown_rx.changed() => {
                    if *shutdown_rx.borrow() { break 'reader; }
                }
                _ = raw_notes.deliver_one(&state), if raw_notes.replay_progress.is_some() => (),
                err = &mut cleanup => break Err(err),
                res = &mut incoming => break res.map_err(Error::from),
            }
        };

        match read_res {
            Ok(None) => {
                // On peer EOF, let an active receiver finish the committed
                // replay. Local shutdown and the stalled-receiver timeout
                // both terminate this drain.
                let err = state.record_error(Error::ConnectionClosed);
                state.fail_all_pending(&err);
                handlers.abort_all();
                let _ = sock.get_ref().shutdown(Shutdown::Both);
                while !raw_notes.pending.is_empty() {
                    tokio::select! {
                        biased;
                        _ = shutdown_rx.changed() => break,
                        _ = raw_notes.deliver_one(&state) => (),
                    }
                }
                break;
            }
            Err(err) => {
                if !*shutdown_rx.borrow() {
                    let err = state.record_error(err);
                    let _ = sock.get_ref().shutdown(Shutdown::Both);
                    state.fail_all_pending(&err);
                }
                break;
            }
            Ok(Some(raw)) => {
                if let Err(err) = dispatch_incoming(
                    raw,
                    &state,
                    &client,
                    &provider,
                    &mut raw_notes,
                    &mut chat_routing,
                    max_concurrent_callbacks,
                    &mut last_core_id,
                    &mut handlers,
                ) {
                    let recorded = state.record_error(err);
                    let _ = sock.get_ref().shutdown(Shutdown::Both);
                    state.fail_all_pending(&recorded);
                    break;
                }
            }
        }
    }

    if !raw_notes.pending.is_empty() {
        raw_notes.interrupt(&state, 0);
    }
    let err = state.record_error(Error::ConnectionClosed);
    let _ = sock.get_ref().shutdown(Shutdown::Both);
    let _ = shutdown_tx.send(true);
    state.fail_all_pending(&err);
    // Abort and reap any in-flight provider handlers so cleanup is complete before exit.
    handlers.abort_all();
    while handlers.join_next().await.is_some() {}
}

#[allow(clippy::too_many_arguments)]
fn dispatch_incoming(
    raw: RawFrame,
    state: &Arc<SharedState>,
    client: &Client,
    provider: &Option<Arc<dyn Provider>>,
    raw_notes: &mut RawNotifications,
    chat_routing: &mut ChatRouting,
    max_concurrent_callbacks: usize,
    last_core_id: &mut u64,
    handlers: &mut JoinSet<()>,
) -> Result<(), Error> {
    // Keep `fd` in a local variable so any early error return closes it immediately.
    let RawFrame { value, fd } = raw;
    let msg = JsonRpcMessage::from_value(value)?;

    match msg {
        JsonRpcMessage::Notification { method, params } => {
            if fd.is_some() {
                drop(fd);
                return Err(Error::Wire(WireError::UnexpectedFd));
            }
            if method == "transfer.ended" {
                if let Some(id) = params.get("transfer").and_then(Value::as_str) {
                    if matches!(
                        state
                            .pending
                            .lock()
                            .expect("pending mutex poisoned")
                            .get(id),
                        Some(PendingEntry::TransferOpen { .. })
                    ) {
                        return Err(WireError::TransferMetadataMismatch(format!(
                            "terminal event before open reply for {id}"
                        ))
                        .into());
                    }
                    let route = state
                        .transfers
                        .lock()
                        .expect("transfers mutex poisoned")
                        .remove(id);
                    if let Some(route) = route {
                        route.finish(params);
                        return Ok(());
                    }
                }
            }
            if state.route_chat(chat_routing, &method, &params) {
                return Ok(());
            }
            raw_notes.push(state, Notification { method, params });
            Ok(())
        }
        JsonRpcMessage::Request { id, method, params } => {
            if fd.is_some() {
                drop(fd);
                return Err(Error::Wire(WireError::UnexpectedFd));
            }
            let Some(seq) = parse_prefixed_id(&id, 'c') else {
                return Err(Error::Wire(WireError::InvalidRequestId(id)));
            };
            if seq <= *last_core_id {
                return Err(Error::Wire(WireError::InvalidRequestId(id)));
            }
            *last_core_id = seq;

            if state.role == Role::Client {
                return state.try_queue(encode_reply(
                    &id,
                    JsonRpcMessage::response_err_value(
                        &id,
                        &RpcError::new(-32601, "client role does not accept callbacks"),
                    ),
                ));
            }
            while handlers.try_join_next().is_some() {}
            if handlers.len() >= max_concurrent_callbacks {
                // A full writer queue makes even this bounded reply impossible;
                // try_queue then reports Capacity and the connection closes.
                return state.try_queue(encode_reply(
                    &id,
                    JsonRpcMessage::response_err_value(
                        &id,
                        &RpcError::with_data(
                            BUSY_ERROR_CODE,
                            "provider callback slots are busy",
                            json!({"kind": "busy"}),
                        ),
                    ),
                ));
            }
            let writer_tx = state.writer_tx.clone();
            let provider = provider.clone();
            let client = client.clone();
            handlers.spawn(async move {
                let callback = handle_incoming_request(&id, &method, params, provider, client);
                let reply_value = CatchUnwind(Box::pin(callback))
                    .await
                    .unwrap_or_else(|Panicked| panicked_reply(&id));
                let bytes = encode_reply(&id, reply_value);
                let _ = writer_tx.send(OutboundFrame { bytes }).await;
            });
            Ok(())
        }
        JsonRpcMessage::ResponseOk { id, result } => {
            let entry = {
                let mut map = state.pending.lock().expect("pending mutex poisoned");
                map.remove(&id)
            };
            let Some(entry) = entry else {
                let had_fd = fd.is_some();
                drop(fd);
                return Err(Error::Wire(WireError::UnmatchedResponse { id, had_fd }));
            };

            if fd.is_some() && !matches!(entry, PendingEntry::TransferOpen { .. }) {
                let err = Error::Wire(WireError::UnexpectedFd);
                entry.fail(err.clone());
                return Err(err);
            }
            match entry {
                PendingEntry::Rpc(tx) | PendingEntry::ChatUnsubscribe(tx) => {
                    let _ = tx.send(Ok(result));
                    Ok(())
                }
                PendingEntry::ChatSubscribe(open) => {
                    let more = state.open_counts(&open.session) != (0, 0);
                    let notes = chat_routing.finish_open(
                        &open.session,
                        result["subscription_id"].as_str(),
                        true,
                        more,
                    );
                    open.accept(client, result, notes);
                    Ok(())
                }
                PendingEntry::RawChatOpen { session, tx } => {
                    let more = state.open_counts(&session) != (0, 0);
                    let id = result["subscription_id"].as_str();
                    let notes = chat_routing.finish_open(&session, id, false, more);
                    if let Some(id) = id.filter(|_| {
                        raw_notes.sink.is_some()
                            && chat::check_destination(&result, &session).is_ok()
                    }) {
                        if !notes.terminated {
                            // Bound the IDs retained for raw chat subscriptions
                            // even if the broker keeps accepting new streams.
                            if chat_routing.raw_ids.len() >= MAX_PENDING_CALLS {
                                raw_notes.interrupt(state, 1);
                                chat_routing.raw_ids.clear();
                            } else {
                                chat_routing.raw_ids.insert(id.to_owned());
                            }
                        }
                        match notes.into_notices() {
                            Ok(notes) => raw_notes.replay(state, notes),
                            Err(_) => raw_notes.interrupt(state, 1),
                        }
                    }
                    let _ = tx.send(Ok(result));
                    Ok(())
                }
                PendingEntry::RawChatClose { id, tx } => {
                    if result["unsubscribed"] == true && result["subscription_id"] == id {
                        chat_routing.raw_ids.remove(&id);
                    }
                    let _ = tx.send(Ok(result));
                    Ok(())
                }
                PendingEntry::TransferOpen {
                    expected_direction,
                    raw,
                } => {
                    let result = validate_open(&id, expected_direction, result, fd);
                    let error = result.as_ref().err().cloned();
                    if let Some(tx) = raw {
                        let _ = tx.send(result);
                    } else if let Ok(opened) = result {
                        if let Some(route) = state
                            .transfers
                            .lock()
                            .expect("transfers mutex poisoned")
                            .get(&id)
                        {
                            route.offer(opened);
                        }
                    }
                    error.map_or(Ok(()), Err)
                }
            }
        }
        JsonRpcMessage::ResponseErr { id, error } => {
            let entry = {
                let mut map = state.pending.lock().expect("pending mutex poisoned");
                map.remove(&id)
            };
            if fd.is_some() {
                drop(fd);
                let err = Error::Wire(WireError::UnexpectedFd);
                if let Some(entry) = entry {
                    entry.fail(err.clone());
                }
                return Err(err);
            }
            let Some(entry) = entry else {
                return Err(Error::Wire(WireError::UnmatchedResponse {
                    id,
                    had_fd: false,
                }));
            };
            if let Some(session) = entry.open_session() {
                chat_routing.finish_open(
                    session,
                    None,
                    false,
                    state.open_counts(session) != (0, 0),
                );
            }
            if let Some(route) = state
                .transfers
                .lock()
                .expect("transfers mutex poisoned")
                .remove(&id)
            {
                route.fail(Error::Rpc(error.clone()));
            }
            entry.fail(Error::Rpc(error));
            Ok(())
        }
    }
}

fn validate_open(
    id: &str,
    direction: PipeDirection,
    result: Value,
    fd: Option<OwnedFd>,
) -> Result<OpenedTransfer, Error> {
    let fd = fd.ok_or_else(|| WireError::MissingFd {
        transfer: id.to_owned(),
    })?;
    let meta = TransferOpenResult::from_value(&result)?;
    if meta.transfer != id {
        return Err(WireError::TransferMetadataMismatch(format!(
            "expected transfer id '{id}', got '{}'",
            meta.transfer
        ))
        .into());
    }
    if meta.fd != direction {
        return Err(WireError::TransferMetadataMismatch(format!(
            "expected fd direction '{}', got '{}'",
            direction.as_str(),
            meta.fd.as_str()
        ))
        .into());
    }
    wire::validate_pipe_fd(fd.as_fd(), direction)?;
    Ok(OpenedTransfer {
        id: id.to_owned(),
        direction,
        fd,
        raw_result: result,
    })
}

async fn handle_incoming_request(
    id: &str,
    method: &str,
    params: Value,
    provider: Option<Arc<dyn Provider>>,
    client: Client,
) -> Value {
    let Some(provider) = provider else {
        return JsonRpcMessage::response_err_value(
            id,
            &RpcError::new(-32601, format!("method not found: {method}")),
        );
    };

    match method {
        "provider.describe" => match provider.describe(client).await {
            Ok(desc) => match serde_json::to_value(desc) {
                Ok(v) => JsonRpcMessage::response_ok_value(id, v),
                Err(e) => JsonRpcMessage::response_err_value(
                    id,
                    &RpcError::new(-32603, format!("failed to serialize description: {e}")),
                ),
            },
            Err(err) => JsonRpcMessage::response_err_value(id, &err),
        },
        "provider.invoke" => {
            let req = match InvokeRequest::from_params(params) {
                Ok(r) => r,
                Err(err) => return JsonRpcMessage::response_err_value(id, &err),
            };
            match provider.invoke(req, client).await {
                Ok(result) => JsonRpcMessage::response_ok_value(id, result),
                Err(err) => JsonRpcMessage::response_err_value(id, &err),
            }
        }
        _ => JsonRpcMessage::response_err_value(
            id,
            &RpcError::new(-32601, format!("method not found: {method}")),
        ),
    }
}

struct Panicked;

/// Polls a handler future and converts a panic into `Err(Panicked)`, so core
/// receives an error reply instead of waiting for its deadline. Aborting the
/// enclosing task still drops the inner future, which preserves cancellation.
struct CatchUnwind<'a, T>(BoxFuture<'a, T>);

impl<T> Future for CatchUnwind<'_, T> {
    type Output = Result<T, Panicked>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        match catch_unwind(AssertUnwindSafe(|| self.0.as_mut().poll(cx))) {
            Ok(Poll::Pending) => Poll::Pending,
            Ok(Poll::Ready(value)) => Poll::Ready(Ok(value)),
            Err(_) => Poll::Ready(Err(Panicked)),
        }
    }
}

fn panicked_reply(id: &str) -> Value {
    JsonRpcMessage::response_err_value(
        id,
        &RpcError::with_data(
            INTERNAL_ERROR_CODE,
            "provider callback failed",
            json!({"kind": "panic"}),
        ),
    )
}
