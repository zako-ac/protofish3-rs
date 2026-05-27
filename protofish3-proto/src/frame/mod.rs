pub mod tag;

pub use tag::PacketTag;

use std::collections::HashMap;

use crate::types::{ChanId, SequenceNumber, XferMode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Msg {
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XferEnd {
    pub final_seq: SequenceNumber,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XferData {
    pub seq: SequenceNumber,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct XferCreditUpdate {
    pub credits: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Ack {
    pub latest_contiguous_seq: SequenceNumber,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Nack {
    pub missing_seqs: Vec<SequenceNumber>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetransEntry {
    pub seq: SequenceNumber,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Retrans {
    pub entries: Vec<RetransEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeReq {
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeRes {
    pub accept: bool,
    pub headers: HashMap<String, String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StreamFrame {
    Msg(Msg),
    XferStart(XferMode),
    XferEnd(XferEnd),
    XferEndAck,
    XferRecvEnd,
    XferData(XferData),
    XferCreditUpdate(XferCreditUpdate),
    XferCreditRequest,
    Ack(Ack),
    Nack(Nack),
    Retrans(Retrans),
    HandshakeReq(HandshakeReq),
    HandshakeRes(HandshakeRes),
    Ping,
}

impl StreamFrame {
    pub fn tag(&self) -> PacketTag {
        match self {
            StreamFrame::Msg(_) => PacketTag::Msg,
            StreamFrame::XferStart(XferMode::Unrel) => PacketTag::XferStartUnrel,
            StreamFrame::XferStart(XferMode::Rel) => PacketTag::XferStartRel,
            StreamFrame::XferStart(XferMode::Dual) => PacketTag::XferStartDual,
            StreamFrame::XferEnd(_) => PacketTag::XferEnd,
            StreamFrame::XferEndAck => PacketTag::XferEndAck,
            StreamFrame::XferRecvEnd => PacketTag::XferRecvEnd,
            StreamFrame::XferData(_) => PacketTag::XferData,
            StreamFrame::XferCreditUpdate(_) => PacketTag::XferCreditUpdate,
            StreamFrame::XferCreditRequest => PacketTag::XferCreditRequest,
            StreamFrame::Ack(_) => PacketTag::Ack,
            StreamFrame::Nack(_) => PacketTag::Nack,
            StreamFrame::Retrans(_) => PacketTag::Retrans,
            StreamFrame::HandshakeReq(_) => PacketTag::HandshakeReq,
            StreamFrame::HandshakeRes(_) => PacketTag::HandshakeRes,
            StreamFrame::Ping => PacketTag::Ping,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatagramPacket {
    pub chan_id: ChanId,
    pub seq: SequenceNumber,
    pub data: Vec<u8>,
}
