use crate::types::ChanId;

#[derive(Debug, thiserror::Error)]
pub enum ProtofishError {
    #[error("codec error: {0}")]
    Codec(String),

    #[error("unknown stream packet tag: 0x{0:02x}")]
    UnknownTag(u8),

    #[error("unknown chan: {0:?}")]
    UnknownChan(ChanId),

    #[error("protocol violation: {0}")]
    ProtocolViolation(String),

    #[error("retransmission buffer overflow")]
    RetransBufferOverflow,

    #[error("handshake rejected by peer")]
    HandshakeRejected,

    #[error("handshake required before traffic on chan {0:?}")]
    HandshakeNotComplete(ChanId),

    #[error("invariant violated: {0}")]
    Unreachable(String),
}

pub type Error = ProtofishError;
pub type Result<T> = std::result::Result<T, Error>;

pub const CLOSE_CODE_NORMAL: u64 = 0x00;
pub const CLOSE_CODE_HANDSHAKE_REJECTED: u64 = 0x01;
pub const CLOSE_CODE_PROTOCOL_VIOLATION: u64 = 0x02;
pub const CLOSE_CODE_KEEPALIVE_TIMEOUT: u64 = 0x03;
