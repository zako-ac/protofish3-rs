use std::collections::HashMap;

use crate::XferMode;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SequenceNumber(pub u32);

#[derive(Debug, Clone)]
pub struct Msg {
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct XferStart {
    pub mode: XferMode,
}

#[derive(Debug, Clone)]
pub struct XferEnd {
    pub final_seq: SequenceNumber,
}

#[derive(Debug, Clone)]
pub struct XferData {
    pub seq: SequenceNumber,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct XferCreditUpdate {
    pub credits: u32,
}

#[derive(Debug, Clone)]
pub struct ACK {
    pub latest_contiguous_seq: SequenceNumber,
}

#[derive(Debug, Clone)]
pub struct NACK {
    pub missing_seqs: Vec<SequenceNumber>,
}

#[derive(Debug, Clone)]
pub struct Retrans {
    pub data: HashMap<SequenceNumber, Vec<u8>>,
}

#[derive(Debug, Clone)]
pub enum Frame {
    Msg(Msg),
    XferStart(XferStart),
    XferEnd(XferEnd),
    XferEndAck,
    XferRecvEnd,
    XferData(XferData),
    XferCreditUpdate(XferCreditUpdate),
    XferCreditRequest,
    ACK(ACK),
    NACK(NACK),
    Retrans(Retrans),
}
