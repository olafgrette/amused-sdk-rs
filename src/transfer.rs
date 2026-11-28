//! Managed pipe admission, ordered cancellation and authoritative transfer receipts.

use std::sync::{Arc, Mutex};

use serde_json::{json, Value};
use thiserror::Error;
use tokio::sync::{watch, OwnedSemaphorePermit};
use tokio::time::{timeout_at, Instant};

use crate::{Client, Error, OpenedTransfer, PipeDirection, RpcError, WireError};

/// Maximum byte count accepted by the transfer protocol.
pub(crate) const MAX_BYTE_COUNT: u64 = (1 << 53) - 1;
/// Per-peer transfer limit, including pending opens and abandoned transfers awaiting a reply.
pub(crate) const MAX_TRANSFERS: usize = 4;

/// Broker confirmation for an accepted, completed transfer.
#[derive(Debug, Clone, PartialEq)]
pub struct TransferReceipt {
    pub bytes: u64,
    pub result: Value,
}

/// Outcome of a managed transfer or one of its local operations.
#[derive(Debug, Clone, Error)]
pub enum TransferError {
    /// The VM file was confirmed. The nested error describes the reference message.
    #[error("image uploaded to {vm_path}; {source}")]
    ImageMessage {
        vm_path: String,
        #[source]
        source: crate::ChatSendError,
    },
    #[error("transfer open was not dispatched: {0}")]
    NotDispatched(#[source] Error),
    #[error("transfer open rejected: {0}")]
    Rejected(#[source] RpcError),
    #[error("transfer cancelled: {0}")]
    Cancelled(String),
    #[error("transfer failed: {0}")]
    Failed(String),
    #[error("transfer outcome unknown: {0}")]
    OutcomeUnknown(String),
    #[error("transfer interrupted: {0}")]
    Interrupted(#[source] Error),
    #[error("local transfer error: {0}")]
    Local(#[source] Error),
}

impl TransferError {
    fn after_admission(remote_possible: bool, error: Error) -> Self {
        match error {
            Error::Rpc(rpc)
                if rpc.code == -32010
                    && rpc
                        .data
                        .as_ref()
                        .is_some_and(|data| data["kind"] == "cancelled") =>
            {
                Self::Cancelled(rpc.message)
            }
            Error::Rpc(rpc) => Self::Rejected(rpc),
            other if remote_possible => Self::OutcomeUnknown(other.to_string()),
            other => Self::Interrupted(other),
        }
    }
}

type Outcome = Result<TransferReceipt, TransferError>;
/// The reader can revoke an offered descriptor until open() takes it. The watch
/// read guard serializes that claim with a terminal decision or disconnect.
pub(crate) struct TransferProgress {
    pipe: Mutex<Option<OpenedTransfer>>,
    terminal: Option<Outcome>,
    cancel_queued: bool,
    remote_possible: bool,
    source_bytes: Option<u64>,
}

impl TransferProgress {
    pub(crate) fn previous_source_done(&self, bytes: u64) -> Option<Result<(), Error>> {
        self.source_bytes.map(|recorded| {
            if recorded == bytes {
                Ok(())
            } else {
                Err(Error::Usage("conflicting source_done byte counts"))
            }
        })
    }
}

pub(crate) struct TransferRoute {
    progress: watch::Sender<TransferProgress>,
    slot: Arc<OwnedSemaphorePermit>,
    direction: PipeDirection,
    pub(crate) deadline: Instant,
    pub(crate) cancel_started: Option<Instant>,
}

impl TransferRoute {
    pub(crate) fn new(
        direction: PipeDirection,
        streaming_upload: bool,
        deadline: Instant,
        slot: Arc<OwnedSemaphorePermit>,
    ) -> (Self, watch::Receiver<TransferProgress>) {
        let (progress, rx) = watch::channel(TransferProgress {
            pipe: Mutex::new(None),
            terminal: None,
            cancel_queued: false,
            remote_possible: streaming_upload,
            source_bytes: None,
        });
        (
            Self {
                progress,
                slot,
                direction,
                deadline,
                cancel_started: None,
            },
            rx,
        )
    }

    pub(crate) fn offer(&self, opened: OpenedTransfer) {
        if self.cancel_started.is_none() {
            self.progress
                .send_modify(|p| *p.pipe.get_mut().expect("pipe mutex poisoned") = Some(opened));
        }
    }

    pub(crate) fn request_cancel(&mut self) {
        if self.cancel_started.is_none() {
            self.cancel_started = Some(Instant::now().min(self.deadline));
            self.progress.send_modify(|p| {
                p.pipe.get_mut().expect("pipe mutex poisoned").take();
            });
        }
    }

    pub(crate) fn cancel_queued(&self) -> bool {
        self.progress.borrow().cancel_queued
    }

    pub(crate) fn mark_cancel_queued(&self) {
        self.progress.send_modify(|p| p.cancel_queued = true);
    }

    pub(crate) fn observe(&self) -> watch::Receiver<TransferProgress> {
        self.progress.subscribe()
    }

    pub(crate) fn commit_source_done(
        &self,
        bytes: u64,
        enqueue: impl FnOnce(),
    ) -> Result<(), Error> {
        if self.direction != PipeDirection::Write {
            enqueue();
            return Ok(());
        }
        // Check the winning count and enqueue the first confirmation under
        // the same guard. A sender may have waited behind another writer.
        let mut result = Ok(());
        self.progress.send_if_modified(|p| {
            if let Some(previous) = p.previous_source_done(bytes) {
                result = previous;
                return false;
            }
            p.remote_possible = true;
            p.source_bytes = Some(bytes);
            enqueue();
            true
        });
        result
    }

    pub(crate) fn fail(self, error: Error) {
        let possible = self.progress.borrow().remote_possible;
        self.decide(Err(TransferError::after_admission(possible, error)));
    }

    pub(crate) fn finish(self, params: Value) {
        let possible = self.progress.borrow().remote_possible;
        let source = self.progress.borrow().source_bytes;
        let completed_write =
            self.direction == PipeDirection::Write && params["status"] == "completed";
        let outcome = if completed_write && source.is_none() {
            Err(TransferError::OutcomeUnknown(
                "broker reported upload completion before source_done".into(),
            ))
        } else {
            parse_ended(possible, params).and_then(|receipt| {
                if let Some(count) = source {
                    if receipt.bytes != count {
                        return Err(TransferError::OutcomeUnknown(format!(
                            "broker reported {} bytes after source_done({count})",
                            receipt.bytes
                        )));
                    }
                }
                Ok(receipt)
            })
        };
        self.decide(outcome);
    }

    fn decide(self, result: Outcome) {
        self.progress.send_modify(|p| {
            if result.is_err() || self.direction == PipeDirection::Write {
                p.pipe.get_mut().expect("pipe mutex poisoned").take();
            }
            p.terminal = Some(result);
            // Revoke first, then free the slot before waking the caller.
            drop(self.slot);
        });
    }
}

fn parse_ended(remote_possible: bool, mut params: Value) -> Outcome {
    let malformed = || {
        TransferError::after_admission(
            remote_possible,
            WireError::TransferMetadataMismatch("invalid transfer.ended receipt".into()).into(),
        )
    };

    if params["status"] == "completed" {
        let bytes = params["bytes"]
            .as_u64()
            .filter(|n| *n <= MAX_BYTE_COUNT)
            .ok_or_else(malformed)?;
        if !params["result"].is_object() {
            return Err(malformed());
        }
        return Ok(TransferReceipt {
            bytes,
            result: params["result"].take(),
        });
    }
    let reason = params["reason"].as_str().ok_or_else(malformed)?.to_owned();
    Err(match params["status"].as_str() {
        Some("failed") => TransferError::Failed(reason),
        Some("cancelled") => TransferError::Cancelled(reason),
        Some("outcome_unknown") => TransferError::OutcomeUnknown(reason),
        _ => malformed(),
    })
}

/// A single admitted open and its terminal receipt. A transferred pipe belongs
/// to the caller and must be closed by its owner. Dropping this handle closes
/// any unclaimed pipe and requests cancellation on the original connection.
pub struct ManagedTransfer {
    id: String,
    client: Client,
    direction: PipeDirection,
    deadline: Instant,
    progress: watch::Receiver<TransferProgress>,
    pipe_claimed: bool,
    cancel_requested: bool,
}

impl std::fmt::Debug for ManagedTransfer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ManagedTransfer")
            .field("id", &self.id)
            .field("deadline", &self.deadline)
            .finish_non_exhaustive()
    }
}

impl ManagedTransfer {
    pub(crate) fn new(
        id: String,
        client: Client,
        direction: PipeDirection,
        deadline: Instant,
        progress: watch::Receiver<TransferProgress>,
    ) -> Self {
        Self {
            id,
            client,
            direction,
            deadline,
            progress,
            pipe_claimed: false,
            cancel_requested: false,
        }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    /// Take the validated pipe once. Dropping a pending wait leaves it awaitable.
    pub async fn open(&mut self) -> Result<OpenedTransfer, TransferError> {
        if self.cancel_requested {
            self.ended().await?;
            return Err(TransferError::Local(Error::Usage(
                "cancel discarded the unclaimed pipe",
            )));
        }
        if self.pipe_claimed {
            return Err(TransferError::Local(Error::Usage("pipe already claimed")));
        }
        let ready = self.progress.wait_for(|p| {
            p.terminal.is_some() || p.pipe.lock().expect("pipe mutex poisoned").is_some()
        });
        if timeout_at(self.deadline, ready).await.is_err() {
            return Err(self.interruption(Error::Timeout));
        }
        let progress = self.progress.borrow();
        if let Some(Err(error)) = &progress.terminal {
            return Err(error.clone());
        }
        if progress.terminal.is_some() && self.direction == PipeDirection::Write {
            return Err(TransferError::OutcomeUnknown(
                "broker reported upload completion before the writer was claimed".into(),
            ));
        }
        let pipe = progress.pipe.lock().expect("pipe mutex poisoned").take();
        if Instant::now() >= self.deadline {
            return Err(if progress.terminal.is_some() {
                TransferError::Local(Error::Timeout)
            } else {
                TransferError::after_admission(progress.remote_possible, Error::Timeout)
            });
        }
        let pipe = pipe.ok_or_else(|| {
            TransferError::after_admission(progress.remote_possible, Error::ConnectionClosed)
        })?;
        self.pipe_claimed = true;
        Ok(pipe)
    }

    fn interruption(&self, err: Error) -> TransferError {
        TransferError::after_admission(self.progress.borrow().remote_possible, err)
    }

    /// Confirm a complete upload after closing its writer. The same count is idempotent.
    pub async fn source_done(&mut self, bytes: u64) -> Result<(), TransferError> {
        if self.direction != PipeDirection::Write || !self.pipe_claimed || self.cancel_requested {
            if let Some(Err(err)) = &self.progress.borrow().terminal {
                return Err(err.clone());
            }
            return Err(TransferError::Local(Error::Usage(
                "source_done requires an opened upload",
            )));
        }
        if bytes > MAX_BYTE_COUNT {
            return Err(TransferError::Local(Error::Usage(
                "source_done byte count exceeds wire limit",
            )));
        }
        let mut observed = self.progress.clone();
        let resolution = async {
            let ready = observed.wait_for(|p| p.source_bytes.is_some() || p.terminal.is_some());
            let progress = timeout_at(self.deadline, ready)
                .await
                .map_err(|_| self.interruption(Error::Timeout))?
                .map_err(|_| self.interruption(Error::ConnectionClosed))?;
            if let Some(previous) = progress.previous_source_done(bytes) {
                return previous.map_err(TransferError::Local);
            }
            match &progress.terminal {
                Some(Err(err)) => Err(err.clone()),
                _ => Err(TransferError::OutcomeUnknown(
                    "broker reported completion before source_done".into(),
                )),
            }
        };
        tokio::pin!(resolution);
        let params = json!({"transfer":self.id,"bytes":bytes});
        tokio::select! {
            biased;
            result = &mut resolution => result,
            sent = self.client.notify_until("transfer.source_done", params, Some(self.deadline), Some(self.progress.clone())) => {
                sent.map_err(|err| match err {
                    Error::Usage(_) => TransferError::Local(err),
                    err => self.interruption(err),
                })?;
                resolution.await
            }
        }
    }

    /// Queue cancellation while a claimed download reader is still open. Closing
    /// it first can make the broker decide a broken-pipe failure. Await `ended`
    /// with the reader still open, then drop the reader.
    pub async fn cancel(&mut self) -> Result<(), TransferError> {
        if !self.cancel_requested {
            self.cancel_requested = true;
            self.client.cancel_managed(&self.id);
            // A completed download can still offer its pipe after route retirement.
            self.progress
                .borrow()
                .pipe
                .lock()
                .expect("pipe mutex poisoned")
                .take();
        }
        let sent = self
            .progress
            .wait_for(|p| p.cancel_queued || p.terminal.is_some());
        let result = match timeout_at(self.deadline, sent).await {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(_)) => Err(Error::ConnectionClosed),
            Err(_) => Err(Error::Timeout),
        };
        result.map_err(|err| self.interruption(err))
    }

    /// Wait for the authoritative decision independently of pipe I/O. This
    /// wait can be dropped and resumed, including in a `tokio::select!` loop.
    pub async fn ended(&mut self) -> Result<TransferReceipt, TransferError> {
        timeout_at(self.deadline, wait_terminal(&mut self.progress))
            .await
            .map_err(|_| self.interruption(Error::Timeout))?
    }
}

impl Drop for ManagedTransfer {
    fn drop(&mut self) {
        if !self.cancel_requested {
            self.client.cancel_managed(&self.id);
        }
    }
}

async fn wait_terminal(rx: &mut watch::Receiver<TransferProgress>) -> Outcome {
    rx.wait_for(|p| p.terminal.is_some())
        .await
        .expect("transfer route publishes a decision before closing")
        .terminal
        .as_ref()
        .expect("matched terminal outcome")
        .clone()
}
