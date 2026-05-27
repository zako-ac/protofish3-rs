pub(crate) mod command;
pub(crate) mod driver;

use std::net::SocketAddr;
use std::sync::Arc;

use protofish3_proto::Role;

use crate::chan::{ChanReceiver, ChanSender};
use crate::connection::command::DriverCommand;
use crate::connection::driver::{AcceptChanRx, DriverHandle, build_chan};
use crate::error::{Error, Result};

/// An established protofish3 connection. Cheap to clone (Arc).
#[derive(Clone, Debug)]
pub struct Connection {
    inner: Arc<ConnectionInner>,
}

pub(crate) struct ConnectionInner {
    pub handle: Arc<DriverHandle>,
    pub accept_chan_rx: Arc<AcceptChanRx>,
}

impl std::fmt::Debug for ConnectionInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("remote_addr", &self.handle.remote_addr)
            .field("role", &self.handle.role)
            .finish()
    }
}

impl Connection {
    pub(crate) fn new(handle: Arc<DriverHandle>, accept_chan_rx: Arc<AcceptChanRx>) -> Self {
        Self {
            inner: Arc::new(ConnectionInner {
                handle,
                accept_chan_rx,
            }),
        }
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.inner.handle.remote_addr
    }

    pub fn role(&self) -> Role {
        self.inner.handle.role
    }

    /// Opens a new (non-handshake) chan and returns the split halves.
    /// Only valid after the connection handshake is complete.
    pub async fn open_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.inner
            .handle
            .send(DriverCommand::OpenChan {
                headers: std::collections::HashMap::new(),
                response: tx,
            })
            .await?;
        let ok = rx.await.map_err(|_| Error::DriverGone)??;
        let chan = build_chan(self.inner.handle.clone(), ok.chan_id, ok.rx);
        Ok(chan.split())
    }

    /// Accepts an incoming non-handshake chan opened by the peer.
    pub async fn accept_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        let mut q = self.inner.accept_chan_rx.rx.lock().await;
        let (chan_id, rx_halves) = q.recv().await.ok_or(Error::DriverGone)?;
        drop(q);
        let chan = build_chan(self.inner.handle.clone(), chan_id, rx_halves);
        Ok(chan.split())
    }

    /// Closes the connection. Idempotent.
    pub fn close(&self, code: u64) {
        let _ = self.inner.handle.try_send(DriverCommand::Close { code });
    }

    /// Returns once the connection has been closed (locally or by the peer).
    pub async fn closed(&self) {
        let mut rx = self.inner.handle.closed.clone();
        while rx.borrow().is_none() {
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub fn close_code(&self) -> Option<u64> {
        *self.inner.handle.closed.borrow()
    }
}
