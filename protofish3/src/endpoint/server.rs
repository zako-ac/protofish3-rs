use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use protofish3_proto::ChanId;
use tokio::sync::oneshot;

use crate::chan::{Chan, ChanReceiver, ChanSender};
use crate::config::{ServerConfig, build_quinn_server};
use crate::connection::Connection;
use crate::connection::command::{ChanRxHalves, DriverCommand};
use crate::connection::driver::{DriverHandle, build_chan, spawn_server};
use crate::error::{Error, Result};

pub struct Server {
    endpoint: quinn::Endpoint,
    cfg: Arc<ServerConfig>,
}

impl Server {
    pub fn bind(cfg: ServerConfig) -> Result<Self> {
        protofish3_proto::validate_config(&cfg.protofish).map_err(Error::Config)?;
        let endpoint = build_quinn_server(&cfg)?;
        Ok(Self {
            endpoint,
            cfg: Arc::new(cfg),
        })
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.endpoint.local_addr()
    }

    pub async fn accept(&self) -> Option<Incoming> {
        let incoming = self.endpoint.accept().await?;
        Some(Incoming {
            incoming,
            cfg: self.cfg.clone(),
        })
    }

    pub fn close(&self, code: u32, reason: &[u8]) {
        self.endpoint.close(quinn::VarInt::from_u32(code), reason);
    }

    pub fn quinn_endpoint(&self) -> &quinn::Endpoint {
        &self.endpoint
    }
}

pub struct Incoming {
    incoming: quinn::Incoming,
    cfg: Arc<ServerConfig>,
}

impl Incoming {
    pub fn remote_addr(&self) -> SocketAddr {
        self.incoming.remote_address()
    }

    pub async fn accept(self) -> Result<HandshakeRequest> {
        let pf = self.cfg.protofish.clone();
        let handshake_timeout = self.cfg.handshake_timeout;
        let quic = self.incoming.await?;
        let (spawn, handshake_rx) = spawn_server(quic, pf);

        let received = tokio::time::timeout(handshake_timeout, handshake_rx.rx)
            .await
            .map_err(|_| Error::HandshakeTimeout)?
            .map_err(|_| Error::DriverGone)?;

        Ok(HandshakeRequest {
            handle: spawn.handle,
            accept_chan_rx: spawn.accept_chan_rx,
            chan_id: received.0,
            headers: received.1,
            rx_halves: Some(received.2),
            timeout: handshake_timeout,
        })
    }
}

pub struct HandshakeRequest {
    handle: Arc<DriverHandle>,
    accept_chan_rx: Arc<crate::connection::driver::AcceptChanRx>,
    chan_id: ChanId,
    headers: HashMap<String, String>,
    rx_halves: Option<ChanRxHalves>,
    #[allow(dead_code)]
    timeout: Duration,
}

impl HandshakeRequest {
    pub fn headers(&self) -> &HashMap<String, String> {
        &self.headers
    }

    pub fn remote_addr(&self) -> SocketAddr {
        self.handle.remote_addr
    }

    pub fn chan_id(&self) -> ChanId {
        self.chan_id
    }

    /// Accepts the handshake. Returns the established `Connection` and the
    /// split halves of the handshake chan.
    pub async fn accept(
        mut self,
        response_headers: HashMap<String, String>,
    ) -> Result<(Connection, ChanSender, ChanReceiver)> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .send(DriverCommand::AcceptHandshake {
                chan_id: self.chan_id,
                accept: true,
                headers: response_headers,
                response: tx,
            })
            .await?;
        rx.await.map_err(|_| Error::DriverGone)??;

        let rx_halves = self.rx_halves.take().expect("rx_halves consumed");
        let chan = build_chan(self.handle.clone(), self.chan_id, rx_halves);
        let (sender, receiver) = Chan { inner: chan.inner }.split();
        let conn = Connection::new(self.handle, self.accept_chan_rx);
        Ok((conn, sender, receiver))
    }

    /// Rejects the handshake; the connection will be closed.
    pub async fn reject(self, response_headers: HashMap<String, String>) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.handle
            .send(DriverCommand::AcceptHandshake {
                chan_id: self.chan_id,
                accept: false,
                headers: response_headers,
                response: tx,
            })
            .await?;
        rx.await.map_err(|_| Error::DriverGone)??;
        Ok(())
    }
}

