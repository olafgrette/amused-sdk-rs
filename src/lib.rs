//! Local Unix-socket JSON-RPC 2.0 + `SCM_RIGHTS` SDK for AMuseD clients and providers.
//!
//! Implement [`Provider`] to publish commands and handle invocations on Linux.
//! [`Connection::connect_provider`] performs the handshake and starts dispatching
//! callbacks. Each callback receives a [`Client`] for requests on the same connection.
//! Await [`Connection::wait_closed`] to serve until disconnect, or use
//! [`Connection::close`] to initiate shutdown.

pub mod chat;
pub mod client;
pub mod error;
mod file_transfer;
mod image_upload;
pub mod pipe;
pub mod rpc;
pub mod transfer;
pub mod turn;
pub mod wire;

pub use chat::{ChatAck, ChatError, ChatSendError, ChatSubscription};
pub use client::{
    BoxFuture, Client, ClientConfig, Connection, OpenedTransfer, PendingTransferOpen, Provider,
};
pub use error::{Error, RpcError, WireError};
pub use pipe::{PipeReader, PipeWriter};
pub use rpc::{
    CommandSpec, HelloResult, InvokeRequest, MediaDestination, Notification, OutputModality,
    ParamSpec, ProviderDescription, Role, TransferOpenParams, TransferOpenResult, PROTOCOL_VERSION,
};
pub use transfer::{ManagedTransfer, TransferError, TransferReceipt};
pub use turn::{
    ChatReply, ChatTurn, ChatTurnError, MessageState, ReplyMessage, ReplyUpdates, TurnEnd, TurnView,
};
pub use wire::{PipeDirection, RawFrame, MAX_FRAME_LEN};
