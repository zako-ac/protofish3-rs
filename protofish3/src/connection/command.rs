use std::collections::HashMap;

use protofish3_proto::{ChanId, SequenceNumber, XferMode};
use tokio::sync::{mpsc, oneshot};

use crate::error::Result;

/// Commands sent from API handles into the driver task.
#[derive(Debug)]
pub(crate) enum DriverCommand {
    OpenChan {
        headers: HashMap<String, String>,
        response: oneshot::Sender<Result<OpenChanOk>>,
    },
    AcceptHandshake {
        chan_id: ChanId,
        accept: bool,
        headers: HashMap<String, String>,
        response: oneshot::Sender<Result<()>>,
    },
    SendMsg {
        chan_id: ChanId,
        data: Vec<u8>,
        response: oneshot::Sender<Result<()>>,
    },
    StartXfer {
        chan_id: ChanId,
        mode: XferMode,
        response: oneshot::Sender<Result<()>>,
    },
    SendXferData {
        chan_id: ChanId,
        data: Vec<u8>,
        response: oneshot::Sender<Result<()>>,
    },
    EndXfer {
        chan_id: ChanId,
        response: oneshot::Sender<Result<()>>,
    },
    RecvEndXfer {
        chan_id: ChanId,
        response: oneshot::Sender<Result<()>>,
    },
    GrantCredits {
        chan_id: ChanId,
        credits: u32,
        response: oneshot::Sender<Result<()>>,
    },
    Close {
        code: u64,
    },
}

#[derive(Debug)]
pub(crate) struct OpenChanOk {
    pub chan_id: ChanId,
    pub rx: ChanRxHalves,
}

/// Events from the driver to a specific channel's xfer consumer.
#[derive(Debug, Clone)]
pub(crate) enum XferEvent {
    Started { mode: XferMode },
    Data { seq: SequenceNumber, data: Vec<u8> },
    Ended,
    RecvEnded,
    EndAcked,
    #[allow(dead_code)]
    CreditsGranted(u32),
}

/// Sinks the driver uses to fan out per-channel app events.
pub(crate) struct ChanSinks {
    pub msg_tx: mpsc::UnboundedSender<Vec<u8>>,
    pub xfer_tx: mpsc::UnboundedSender<XferEvent>,
}

#[derive(Debug)]
pub(crate) struct ChanRxHalves {
    pub msg_rx: mpsc::UnboundedReceiver<Vec<u8>>,
    pub xfer_rx: mpsc::UnboundedReceiver<XferEvent>,
}

pub(crate) fn chan_channels() -> (ChanSinks, ChanRxHalves) {
    let (msg_tx, msg_rx) = mpsc::unbounded_channel();
    let (xfer_tx, xfer_rx) = mpsc::unbounded_channel();
    (
        ChanSinks { msg_tx, xfer_tx },
        ChanRxHalves { msg_rx, xfer_rx },
    )
}
