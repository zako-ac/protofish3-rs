use std::collections::HashMap;

use crate::types::{ChanId, XferMode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AppEvent {
    ChanOpened {
        id: ChanId,
    },
    ChanClosed {
        id: ChanId,
        code: u64,
    },
    HandshakeRequested {
        id: ChanId,
        headers: HashMap<String, String>,
    },
    HandshakeCompleted {
        id: ChanId,
        accepted: bool,
        headers: HashMap<String, String>,
    },
    MsgReceived {
        id: ChanId,
        data: Vec<u8>,
    },
    XferStarted {
        id: ChanId,
        mode: XferMode,
    },
    XferData {
        id: ChanId,
        seq: crate::types::SequenceNumber,
        data: Vec<u8>,
    },
    XferEnded {
        id: ChanId,
    },
    XferRecvEnded {
        id: ChanId,
    },
    XferEndAcked {
        id: ChanId,
    },
    XferCreditsGranted {
        id: ChanId,
        credits: u32,
    },
    ConnectionClosed {
        code: u64,
    },
}
