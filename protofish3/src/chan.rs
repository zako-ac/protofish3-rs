use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use protofish3_proto::{ChanId, XferMode};
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::connection::command::{DriverCommand, XferEvent};
use crate::connection::driver::DriverHandle;
use crate::error::{Error, Result};
use crate::xfer::{DualRecvXfer, RecvXfer, SendXfer, XferRecv, spawn_dual_fanout};

/// Per-channel inner state shared between the sender and receiver halves.
pub(crate) struct ChanInner {
    pub id: ChanId,
    pub handle: Arc<DriverHandle>,
    pub msg_rx: Mutex<mpsc::UnboundedReceiver<Vec<u8>>>,
    pub xfer_rx: Mutex<mpsc::UnboundedReceiver<XferEvent>>,
    /// Set while a `SendXfer` is alive on this chan.
    pub xfer_active_send: AtomicBool,
    /// Set while a `RecvXfer` is alive on this chan.
    pub xfer_active_recv: AtomicBool,
}

impl std::fmt::Debug for ChanInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChanInner").field("id", &self.id).finish()
    }
}

/// Unsplit chan handle, returned from `Connection` constructors. Call
/// [`Chan::split`] to obtain the send/recv halves.
#[derive(Debug)]
pub struct Chan {
    pub(crate) inner: Arc<ChanInner>,
}

impl Chan {
    pub fn id(&self) -> ChanId {
        self.inner.id
    }

    pub fn split(self) -> (ChanSender, ChanReceiver) {
        (
            ChanSender {
                inner: self.inner.clone(),
            },
            ChanReceiver { inner: self.inner },
        )
    }
}

/// Send half of a chan. Cheap to `Clone` — multiple tasks may send concurrently.
#[derive(Clone, Debug)]
pub struct ChanSender {
    pub(crate) inner: Arc<ChanInner>,
}

impl ChanSender {
    pub fn id(&self) -> ChanId {
        self.inner.id
    }

    /// Sends a discrete message on this chan.
    pub async fn send_msg(&self, data: Vec<u8>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .handle
            .send(DriverCommand::SendMsg {
                chan_id: self.inner.id,
                data,
                response: tx,
            })
            .await?;
        rx.await.map_err(|_| Error::DriverGone)?
    }

    /// Begins an outbound transfer on this chan. Returns a `SendXfer` handle.
    ///
    /// The protocol allows only one outbound transfer per chan at a time; if
    /// another `SendXfer` is alive the proto will return a protocol violation.
    pub async fn start_xfer(&self, mode: XferMode) -> Result<SendXfer> {
        if self
            .inner
            .xfer_active_send
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Error::Proto(protofish3_proto::Error::ProtocolViolation(
                "outbound xfer already active".into(),
            )));
        }
        let (tx, rx) = oneshot::channel();
        self.inner
            .handle
            .send(DriverCommand::StartXfer {
                chan_id: self.inner.id,
                mode,
                response: tx,
            })
            .await?;
        if let Err(err) = rx.await.map_err(|_| Error::DriverGone)? {
            self.inner
                .xfer_active_send
                .store(false, Ordering::Release);
            return Err(err);
        }
        Ok(SendXfer::new(self.inner.clone(), mode))
    }
}

/// Receive half of a chan. Unique consumer — not `Clone`.
#[derive(Debug)]
pub struct ChanReceiver {
    pub(crate) inner: Arc<ChanInner>,
}

impl ChanReceiver {
    pub fn id(&self) -> ChanId {
        self.inner.id
    }

    /// Receives the next discrete message on this chan.
    pub async fn recv_msg(&mut self) -> Result<Vec<u8>> {
        let mut rx = self.inner.msg_rx.lock().await;
        rx.recv().await.ok_or(Error::ChanClosed(self.inner.id))
    }

    /// Accepts an incoming transfer. Waits for the peer's `XferStart` and
    /// returns the appropriate stream type for the negotiated mode:
    /// - [`XferMode::Rel`] / [`XferMode::Unrel`] → [`XferRecv::Single`]
    /// - [`XferMode::Dual`] → [`XferRecv::Dual`] with separate unrel/rel streams
    pub async fn accept_xfer(&mut self) -> Result<XferRecv<'_>> {
        if self
            .inner
            .xfer_active_recv
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return Err(Error::Proto(protofish3_proto::Error::ProtocolViolation(
                "inbound xfer already active".into(),
            )));
        }
        let mode = {
            let mut xfer_rx = self.inner.xfer_rx.lock().await;
            loop {
                match xfer_rx.recv().await {
                    Some(XferEvent::Started { mode }) => break mode,
                    Some(other) => {
                        tracing::warn!(?other, "unexpected xfer event before XferStarted");
                    }
                    None => {
                        self.inner
                            .xfer_active_recv
                            .store(false, Ordering::Release);
                        return Err(Error::ChanClosed(self.inner.id));
                    }
                }
            }
        };

        if mode == XferMode::Dual {
            let (unrel, rel) = spawn_dual_fanout(self.inner.clone());
            Ok(XferRecv::Dual(DualRecvXfer::new(
                self.inner.clone(),
                self,
                unrel,
                rel,
            )))
        } else {
            Ok(XferRecv::Single(RecvXfer::new(self.inner.clone(), self, mode)))
        }
    }
}
