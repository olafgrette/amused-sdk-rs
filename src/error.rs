use std::fmt;
use std::io;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::Value;
use thiserror::Error;

use crate::wire::PipeDirection;

/// JSON-RPC 2.0 error object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcError {
    pub code: i64,
    pub message: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<Value>,
}

impl RpcError {
    pub fn new(code: i64, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            data: None,
        }
    }

    pub fn with_data(code: i64, message: impl Into<String>, data: Value) -> Self {
        Self {
            code,
            message: message.into(),
            data: Some(data),
        }
    }
}

impl fmt::Display for RpcError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "JSON-RPC error {}: {}", self.code, self.message)
    }
}

impl std::error::Error for RpcError {}

/// Framing, ancillary-data, and wire-level validation failures.
///
/// Any `WireError` invalidates the owning Unix control connection.
#[derive(Debug, Clone, Error)]
pub enum WireError {
    #[error("socket I/O error: {0}")]
    Io(#[source] Arc<io::Error>),

    #[error("unexpected EOF while reading frame")]
    UnexpectedEof,

    #[error("socket write made zero progress")]
    WriteZero,

    #[error("frame write timed out")]
    WriteTimeout,

    #[error("frame read timed out")]
    ReadTimeout,

    #[error("invalid frame length: {0} (must be 1..=1048576)")]
    InvalidFrameLength(usize),

    #[error("invalid JSON payload: {0}")]
    InvalidJson(String),

    #[error("frame payload must be a JSON object")]
    NotJsonObject,

    #[error("malformed JSON-RPC 2.0 message: {0}")]
    MalformedJsonRpc(String),

    #[error("ancillary control data was truncated (MSG_CTRUNC)")]
    AncillaryTruncated,

    #[error("unexpected or malformed ancillary control message")]
    UnexpectedAncillary,

    #[error("misplaced file descriptor(s) ({count}) received after byte 0")]
    MisplacedFd { count: usize },

    #[error("too many file descriptors ({count}) received on byte 0")]
    ExtraFds { count: usize },

    #[error("unexpected file descriptor on frame that allows none")]
    UnexpectedFd,

    #[error("missing file descriptor on transfer.open success response for {transfer}")]
    MissingFd { transfer: String },

    #[error("received descriptor is not a pipe (FIFO)")]
    InvalidFdType,

    #[error("received pipe access mode ({actual_accmode}) does not match expected {expected:?}")]
    InvalidFdDirection {
        expected: PipeDirection,
        actual_accmode: libc::c_int,
    },

    #[error("transfer.open response metadata mismatch: {0}")]
    TransferMetadataMismatch(String),

    #[error("invalid or out-of-order request ID: {0}")]
    InvalidRequestId(String),

    #[error("unmatched response ID {id} (had_fd={had_fd})")]
    UnmatchedResponse { id: String, had_fd: bool },
}

impl From<io::Error> for WireError {
    fn from(err: io::Error) -> Self {
        Self::Io(Arc::new(err))
    }
}

/// Top-level SDK error type.
#[derive(Debug, Clone, Error)]
pub enum Error {
    #[error("wire protocol error: {0}")]
    Wire(#[from] WireError),

    #[error("{0}")]
    Rpc(#[from] RpcError),

    #[error("unsupported protocol version: expected {expected}, got {actual}")]
    UnsupportedVersion { expected: u32, actual: u64 },

    #[error("connection closed")]
    ConnectionClosed,

    #[error("connection capacity exceeded")]
    Capacity,

    /// The encoded control frame exceeds `MAX_FRAME_LEN`. Detected before any
    /// byte is queued, so the connection and other calls are unaffected.
    #[error("control frame of {len} bytes exceeds the {limit}-byte limit")]
    FrameTooLarge { len: usize, limit: usize },

    /// The local deadline expired. If the request was queued, its ID stays
    /// reserved until a late reply drains it or the connection closes.
    #[error("request timed out")]
    Timeout,

    /// The negotiated `hello` grants do not include this operation. Checked
    /// locally before enqueue; core still authorizes every request it receives.
    #[error("operation not granted: {operation}")]
    Denied { operation: String },

    /// Invalid connection configuration or API use, rejected locally.
    #[error("invalid SDK usage: {0}")]
    Usage(&'static str),

    #[error("pipe I/O error: {0}")]
    PipeIo(#[source] Arc<io::Error>),
}

impl Error {
    pub fn pipe_io(err: io::Error) -> Self {
        Self::PipeIo(Arc::new(err))
    }
}
