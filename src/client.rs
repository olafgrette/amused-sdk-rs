//! Duplex Unix-socket client and provider connection for AMuseD Phase 2.

use std::collections::{BTreeSet, HashMap};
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
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::error::{Error, RpcError, WireError};
use crate::pipe::{PipeReader, PipeWriter};
use crate::rpc::{
    format_peer_id, parse_prefixed_id, HelloResult, InvokeRequest, JsonRpcMessage, Notification,
    ProviderDescription, Role, TransferOpenParams, TransferOpenResult, PROTOCOL_VERSION,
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
    /// Maximum number of in-flight outbound requests tracked on this connection.
    pub max_pending_requests: usize,
    /// Maximum number of concurrent incoming provider callback tasks (`describe`/`invoke`).
    /// A request beyond this limit gets a `BUSY_ERROR_CODE` reply.
    pub max_concurrent_callbacks: usize,
    /// Time allowed to enqueue and receive a reply for an RPC or transfer open.
    pub request_timeout: Duration,
    /// Optional channel receiving incoming notifications (non-blocking `try_send`).
    ///
    /// The reader never waits for this receiver. If the channel is full, the SDK
    /// drops its sender, so the receiver sees the end of the stream after the
    /// buffered items, and [`Client::notifications_interrupted`] returns true.
    /// RPC traffic continues. Do not keep other clones of this sender, or the
    /// receiver cannot observe the interruption.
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

enum PendingEntry {
    Rpc(oneshot::Sender<Result<Value, Error>>),
    TransferOpen {
        expected_direction: PipeDirection,
        tx: oneshot::Sender<Result<OpenedTransfer, Error>>,
    },
}

struct SharedState {
    hello: HelloResult,
    role: Role,
    last_id: Mutex<u64>,
    pending: Mutex<HashMap<String, PendingEntry>>,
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

    fn fail_all_pending(&self, err: &Error) {
        let drained: Vec<PendingEntry> = {
            let mut map = self.pending.lock().expect("pending mutex poisoned");
            map.drain().map(|(_, v)| v).collect()
        };
        for entry in drained {
            match entry {
                PendingEntry::Rpc(tx) => {
                    let _ = tx.send(Err(err.clone()));
                }
                PendingEntry::TransferOpen { tx, .. } => {
                    let _ = tx.send(Err(err.clone()));
                }
            }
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
            self.enqueue(method, &params, PendingEntry::Rpc(tx)).await?;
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
        let bytes = encode_value(&JsonRpcMessage::notification_value(method, params))?;
        let permit =
            tokio::time::timeout(self.state.request_timeout, self.state.writer_tx.reserve())
                .await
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
                    tx,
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
        if pending.len() >= self.state.max_pending_requests {
            return Err(Error::Capacity);
        }
        let mut last_id = self.state.last_id.lock().expect("last_id mutex poisoned");
        let next = last_id.checked_add(1).ok_or(Error::Capacity)?;
        let id = format_peer_id(next);
        // The exact size check consumes no ID on failure.
        let bytes = encode_request(&id, &method_json, &params_json)?;
        *last_id = next;
        pending.insert(id.clone(), entry);
        permit.send(OutboundFrame { bytes });
        Ok(id)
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
    mut notification_tx: Option<mpsc::Sender<Notification>>,
    max_concurrent_callbacks: usize,
    partial_frame_timeout: Duration,
    shutdown_tx: watch::Sender<bool>,
) {
    let mut shutdown_rx = shutdown_tx.subscribe();
    let mut last_core_id: u64 = 0;
    let mut handlers: JoinSet<()> = JoinSet::new();

    while !*shutdown_rx.borrow_and_update() {
        // Reap any completed handler tasks to prevent unbounded JoinSet growth.
        while handlers.try_join_next().is_some() {}

        let read_res = tokio::select! {
            biased;
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    break;
                }
                continue;
            }
            res = wire::recv_frame_with_timeout(&sock, Some(partial_frame_timeout)) => res,
        };

        match read_res {
            Ok(None) => {
                // Clean EOF at a frame boundary.
                state.fail_all_pending(&state.terminal_or_closed());
                break;
            }
            Err(wire_err) => {
                if !*shutdown_rx.borrow() {
                    let err = state.record_error(Error::Wire(wire_err));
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
                    &mut notification_tx,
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
    notification_tx: &mut Option<mpsc::Sender<Notification>>,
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
                    let pending = state.pending.lock().expect("pending mutex poisoned");
                    if matches!(pending.get(id), Some(PendingEntry::TransferOpen { .. })) {
                        return Err(WireError::TransferMetadataMismatch(format!(
                            "terminal event before open reply for {id}"
                        ))
                        .into());
                    }
                }
            }
            if let Some(tx) = notification_tx.as_ref() {
                match tx.try_send(Notification { method, params }) {
                    Ok(()) => {}
                    Err(TrySendError::Full(_)) => {
                        // Never stall the reader. Ending the stream is the
                        // explicit interruption; the consumer decides recovery.
                        *notification_tx = None;
                        state.notifications_dropped.fetch_add(1, Ordering::Relaxed);
                        state
                            .notifications_interrupted
                            .store(true, Ordering::Release);
                    }
                    Err(TrySendError::Closed(_)) => {
                        // The application stopped listening.
                        *notification_tx = None;
                    }
                }
            } else if state.notifications_interrupted.load(Ordering::Acquire) {
                state.notifications_dropped.fetch_add(1, Ordering::Relaxed);
            }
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

            match entry {
                PendingEntry::Rpc(tx) => {
                    if fd.is_some() {
                        drop(fd);
                        let err = Error::Wire(WireError::UnexpectedFd);
                        let _ = tx.send(Err(err.clone()));
                        return Err(err);
                    }
                    let _ = tx.send(Ok(result));
                    Ok(())
                }
                PendingEntry::TransferOpen {
                    expected_direction,
                    tx,
                } => {
                    let Some(owned_fd) = fd else {
                        let err = Error::Wire(WireError::MissingFd { transfer: id });
                        let _ = tx.send(Err(err.clone()));
                        return Err(err);
                    };
                    let meta = match TransferOpenResult::from_value(&result) {
                        Ok(meta) => meta,
                        Err(wire_err) => {
                            drop(owned_fd);
                            let err = Error::Wire(wire_err);
                            let _ = tx.send(Err(err.clone()));
                            return Err(err);
                        }
                    };
                    if meta.transfer != id {
                        drop(owned_fd);
                        let err = Error::Wire(WireError::TransferMetadataMismatch(format!(
                            "expected transfer id '{id}', got '{}'",
                            meta.transfer
                        )));
                        let _ = tx.send(Err(err.clone()));
                        return Err(err);
                    }
                    if meta.fd != expected_direction {
                        drop(owned_fd);
                        let err = Error::Wire(WireError::TransferMetadataMismatch(format!(
                            "expected fd direction '{}', got '{}'",
                            expected_direction.as_str(),
                            meta.fd.as_str()
                        )));
                        let _ = tx.send(Err(err.clone()));
                        return Err(err);
                    }
                    if let Err(wire_err) =
                        wire::validate_pipe_fd(owned_fd.as_fd(), expected_direction)
                    {
                        drop(owned_fd);
                        let err = Error::Wire(wire_err);
                        let _ = tx.send(Err(err.clone()));
                        return Err(err);
                    }

                    let opened = OpenedTransfer {
                        id,
                        direction: expected_direction,
                        fd: owned_fd,
                        raw_result: result,
                    };
                    // If the caller dropped PendingTransferOpen, `tx.send` returns Err(Ok(opened)),
                    // which immediately drops `opened` and closes `owned_fd`.
                    let _ = tx.send(Ok(opened));
                    Ok(())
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
                    match entry {
                        PendingEntry::Rpc(tx) => {
                            let _ = tx.send(Err(err.clone()));
                        }
                        PendingEntry::TransferOpen { tx, .. } => {
                            let _ = tx.send(Err(err.clone()));
                        }
                    }
                }
                return Err(err);
            }
            let Some(entry) = entry else {
                return Err(Error::Wire(WireError::UnmatchedResponse {
                    id,
                    had_fd: false,
                }));
            };
            match entry {
                PendingEntry::Rpc(tx) => {
                    let _ = tx.send(Err(Error::Rpc(error)));
                }
                PendingEntry::TransferOpen { tx, .. } => {
                    let _ = tx.send(Err(Error::Rpc(error)));
                }
            }
            Ok(())
        }
    }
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
