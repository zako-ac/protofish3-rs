use protofish3_proto::{ChanId, StreamId};

#[derive(thiserror::Error, Debug)]
pub enum Error {
    #[error("protocol: {0}")]
    Proto(#[from] protofish3_proto::Error),

    #[error("quinn connection: {0}")]
    Quic(#[from] quinn::ConnectionError),

    #[error("quinn connect: {0}")]
    Connect(#[from] quinn::ConnectError),

    #[error("quinn write: {0}")]
    Write(#[from] quinn::WriteError),

    #[error("quinn read: {0}")]
    Read(#[from] quinn::ReadError),

    #[error("quinn read-exact: {0}")]
    ReadExact(#[from] quinn::ReadExactError),

    #[error("quinn send-datagram: {0}")]
    SendDatagram(#[from] quinn::SendDatagramError),

    #[error("io: {0}")]
    Io(#[from] std::io::Error),

    #[error("tls: {0}")]
    Tls(String),

    #[error("endpoint: {0}")]
    Endpoint(String),

    #[error("invalid config: {0}")]
    Config(String),

    #[error("connection closed (code={0})")]
    ConnectionClosed(u64),

    #[error("chan {0:?} closed")]
    ChanClosed(ChanId),

    #[error("handshake rejected by peer")]
    HandshakeRejected,

    #[error("handshake timeout")]
    HandshakeTimeout,

    #[error("driver gone")]
    DriverGone,

    #[error("max reconnect retries exceeded")]
    MaxRetriesExceeded,

    #[error("stream id mismatch: expected {expected:?}, got {got:?}")]
    StreamIdMismatch { expected: StreamId, got: StreamId },
}

pub type Result<T> = std::result::Result<T, Error>;
