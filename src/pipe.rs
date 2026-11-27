//! Nonblocking, owned transfer pipe ends. Dropping the writer delivers EOF.
pub use tokio::net::unix::pipe::{Receiver as PipeReader, Sender as PipeWriter};
