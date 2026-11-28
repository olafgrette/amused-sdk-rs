//! Local Unix-socket JSON-RPC 2.0 + `SCM_RIGHTS` SDK for AMuseD clients and providers.
//!
//! Clients and providers share a duplex connection for callbacks, chat, and pipe transfers.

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
pub use turn::{ChatReply, ChatTurn, ChatTurnError};
pub use wire::{PipeDirection, RawFrame, MAX_FRAME_LEN};
