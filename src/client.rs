//! Duplex Unix-socket client and provider connection for AMuseD Phase 2.

use std::collections::HashMap;
use std::future::Future;
use std::net::Shutdown;
use std::os::fd::{AsFd, OwnedFd};
use std::os::unix::net::UnixStream;
use std::path::Path;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use serde_json::{json, Value};
use tokio::io::unix::AsyncFd;
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::{JoinHandle, JoinSet};

use crate::error::{Error, RpcError, WireError};
use crate::pipe::{PipeReader, PipeWriter};
use crate::rpc::{
    format_peer_id, parse_prefixed_id, HelloResult, InvokeRequest, JsonRpcMessage, Notification,
    ProviderDescription, Role, TransferOpenParams, TransferOpenResult, PROTOCOL_VERSION,
};
use crate::wire::{self, PipeDirection, RawFrame};

const MAX_PENDING_CALLS: usize = 64;
const MAX_CALLBACKS: usize = 64;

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
    pub max_concurrent_callbacks: usize,
    /// Optional channel receiving incoming notifications (non-blocking `try_send`).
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
    rx: oneshot::Receiver<Result<OpenedTransfer, Error>>,
    state: Arc<SharedState>,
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
        match Pin::new(&mut self.rx).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(Ok(res)) => Poll::Ready(res),
            Poll::Ready(Err(_)) => Poll::Ready(Err(self.state.terminal_or_closed())),
        }
    }
}

struct OutboundFrame {
    value: Value,
    fd: Option<OwnedFd>,
}

enum PendingEntry {
    Rpc(oneshot::Sender<Result<Value, Error>>),
    TransferOpen {
        expected_direction: PipeDirection,
        tx: oneshot::Sender<Result<OpenedTransfer, Error>>,
    },
}

struct SharedState {
    last_id: Mutex<u64>,
    pending: Mutex<HashMap<String, PendingEntry>>,
    max_pending_requests: usize,
    terminal_error: Mutex<Option<Error>>,
    writer_tx: mpsc::Sender<OutboundFrame>,
}

impl SharedState {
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
    /// Current number of in-flight outbound requests awaiting responses.
    pub fn pending_count(&self) -> usize {
        self.state
            .pending
            .lock()
            .expect("pending mutex poisoned")
            .len()
    }

    /// Issue a generic JSON-RPC 2.0 request and await its `result`.
    pub async fn call(&self, method: &str, params: Value) -> Result<Value, Error> {
        let (tx, rx) = oneshot::channel();
        self.enqueue(method, params, PendingEntry::Rpc(tx)).await?;
        match rx.await {
            Ok(res) => res,
            Err(_) => Err(self.state.terminal_or_closed()),
        }
    }

    /// Issue `status.get {}` and return the broker's status object.
    pub async fn status_get(&self) -> Result<Value, Error> {
        self.call("status.get", json!({})).await
    }

    /// Send a JSON-RPC 2.0 notification (no response expected).
    pub async fn notify(&self, method: &str, params: Value) -> Result<(), Error> {
        let frame = OutboundFrame {
            value: JsonRpcMessage::notification_value(method, params),
            fd: None,
        };
        self.state
            .writer_tx
            .send(frame)
            .await
            .map_err(|_| self.state.terminal_or_closed())
    }

    /// Enqueue a `transfer.open` request in strict wire order and return a future
    /// that resolves when the broker replies (allowing concurrent/reverse-order opens).
    pub async fn start_transfer_open(
        &self,
        params: TransferOpenParams,
    ) -> Result<PendingTransferOpen, Error> {
        let expected_direction = params.expected_direction();
        let json_params = params.to_json_params();

        let (tx, rx) = oneshot::channel();
        let id = self
            .enqueue(
                "transfer.open",
                json_params,
                PendingEntry::TransferOpen {
                    expected_direction,
                    tx,
                },
            )
            .await?;

        Ok(PendingTransferOpen {
            id,
            rx,
            state: Arc::clone(&self.state),
        })
    }

    /// Convenience wrapper to enqueue and immediately await a single `transfer.open`.
    pub async fn open_transfer(&self, params: TransferOpenParams) -> Result<OpenedTransfer, Error> {
        self.start_transfer_open(params).await?.await
    }

    async fn enqueue(
        &self,
        method: &str,
        params: Value,
        entry: PendingEntry,
    ) -> Result<String, Error> {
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
        *last_id = last_id.checked_add(1).ok_or(Error::Capacity)?;
        let id = format_peer_id(*last_id);
        pending.insert(id.clone(), entry);
        permit.send(OutboundFrame {
            value: JsonRpcMessage::request_value(&id, method, params),
            fd: None,
        });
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
    hello: HelloResult,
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
        stream.set_nonblocking(true).map_err(WireError::from)?;
        let sock = Arc::new(AsyncFd::new(stream).map_err(WireError::from)?);
        if config.write_queue_capacity == 0
            || config.max_pending_requests == 0
            || config.max_concurrent_callbacks == 0
        {
            return Err(Error::Capacity);
        }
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
        if hello.role.is_some_and(|granted| granted != role) {
            return Err(WireError::MalformedJsonRpc("unexpected hello role".into()).into());
        }

        let state = Arc::new(SharedState {
            last_id: Mutex::new(1),
            pending: Mutex::new(HashMap::new()),
            max_pending_requests: config.max_pending_requests,
            terminal_error: Mutex::new(None),
            writer_tx,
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
            shutdown_rx,
        ));

        Ok(Self {
            client,
            hello,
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
        &self.hello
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
        if let Err(wire_err) =
            wire::send_frame(&sock, &frame.value, frame.fd, Some(write_timeout)).await
        {
            if !*shutdown_rx.borrow() {
                let err = state.record_error(Error::Wire(wire_err));
                let _ = sock.get_ref().shutdown(Shutdown::Both);
                state.fail_all_pending(&err);
            }
            break;
        }
    }
    // Drain any queued frames so any held FDs are closed promptly.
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
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let mut last_core_id: u64 = 0;
    let mut handlers: JoinSet<()> = JoinSet::new();

    loop {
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
                    &notification_tx,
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
    notification_tx: &Option<mpsc::Sender<Notification>>,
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
            if let Some(tx) = notification_tx {
                tx.try_send(Notification { method, params })
                    .map_err(|_| Error::Capacity)?;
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

            while handlers.try_join_next().is_some() {}
            if handlers.len() >= max_concurrent_callbacks {
                return Err(Error::Capacity);
            }
            let writer_tx = state.writer_tx.clone();
            let provider = provider.clone();
            let client = client.clone();
            handlers.spawn(async move {
                let reply_value =
                    handle_incoming_request(&id, &method, params, provider, client).await;
                let _ = writer_tx
                    .send(OutboundFrame {
                        value: reply_value,
                        fd: None,
                    })
                    .await;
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
