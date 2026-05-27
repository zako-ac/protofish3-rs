use crate::error::{Error, Result};

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PacketTag {
    Msg = 0x00,
    XferStartUnrel = 0x01,
    XferStartRel = 0x02,
    XferStartDual = 0x03,
    XferEnd = 0x04,
    XferEndAck = 0x05,
    XferRecvEnd = 0x06,
    XferData = 0x07,
    XferCreditUpdate = 0x08,
    XferCreditRequest = 0x09,
    Ack = 0x0A,
    Nack = 0x0B,
    Retrans = 0x0C,
    HandshakeReq = 0x0D,
    HandshakeRes = 0x0E,
    Ping = 0x0F,
}

impl PacketTag {
    pub fn as_u8(self) -> u8 {
        self as u8
    }
}

impl TryFrom<u8> for PacketTag {
    type Error = Error;
    fn try_from(value: u8) -> Result<Self> {
        Ok(match value {
            0x00 => Self::Msg,
            0x01 => Self::XferStartUnrel,
            0x02 => Self::XferStartRel,
            0x03 => Self::XferStartDual,
            0x04 => Self::XferEnd,
            0x05 => Self::XferEndAck,
            0x06 => Self::XferRecvEnd,
            0x07 => Self::XferData,
            0x08 => Self::XferCreditUpdate,
            0x09 => Self::XferCreditRequest,
            0x0A => Self::Ack,
            0x0B => Self::Nack,
            0x0C => Self::Retrans,
            0x0D => Self::HandshakeReq,
            0x0E => Self::HandshakeRes,
            0x0F => Self::Ping,
            other => return Err(Error::UnknownTag(other)),
        })
    }
}
