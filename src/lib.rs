//! Local Unix-socket JSON-RPC 2.0 + `SCM_RIGHTS` SDK for AMuseD clients and providers.
//!
//! Implements the Appendix D framing and descriptor-handoff protocol and the Phase 2
//! duplex client/provider connection surface.

pub mod chat;
pub mod client;
pub mod error;
pub mod pipe;
pub mod rpc;
pub mod turn;
pub mod wire;

pub use chat::{ChatAck, ChatError, ChatSendError, ChatSubscription};
pub use client::{
    BoxFuture, Client, ClientConfig, Connection, OpenedTransfer, PendingTransferOpen, Provider,
};
pub use error::{Error, RpcError, WireError};
pub use pipe::{PipeReader, PipeWriter};
pub use rpc::{
    CommandSpec, HelloResult, InvokeRequest, Notification, ParamSpec, ProviderDescription, Role,
    TransferOpenParams, TransferOpenResult, PROTOCOL_VERSION,
};
pub use turn::{ChatReply, ChatTurn, ChatTurnError};
pub use wire::{PipeDirection, RawFrame, MAX_FRAME_LEN};
