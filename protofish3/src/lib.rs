//! Async wrapper for `protofish3-proto` over QUIC (`quinn`).
//!
//! Provides `Server`/`Client` endpoints, a `Connection` handle, split
//! `ChanSender`/`ChanReceiver` halves per channel, and `SendXfer`/`RecvXfer`
//! for credit-aware transfers. A `ReconnectingClient` adds transparent
//! retry with exponential backoff.

pub mod chan;
pub mod config;
pub mod connection;
pub mod endpoint;
pub mod error;
pub mod reconnect;
pub mod xfer;

pub use chan::{Chan, ChanReceiver, ChanSender};
pub use config::{ClientConfig, ServerConfig};
pub use connection::Connection;
pub use endpoint::{Client, HandshakeRequest, Incoming, Server};
pub use error::{Error, Result};
pub use reconnect::{ReconnectConfig, ReconnectingClient};
pub use xfer::{DualRecvXfer, RecvXfer, RelStream, SendXfer, UnrelStream, XferRecv};

pub use protofish3_proto::{
    ChanId, ProtofishConfig, Role, SequenceNumber, StreamId, XferMode,
};
