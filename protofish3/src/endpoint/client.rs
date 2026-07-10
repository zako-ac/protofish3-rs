use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use tokio::sync::oneshot;

use crate::chan::{Chan, ChanReceiver, ChanSender};
use crate::config::{ClientConfig, build_quinn_client};
use crate::connection::Connection;
use crate::connection::command::DriverCommand;
use crate::connection::driver::{build_chan, spawn_client};
use crate::error::{Error, Result};

pub struct Client {
    endpoint: quinn::Endpoint,
    cfg: Arc<ClientConfig>,
}

impl Client {
    pub fn bind(cfg: ClientConfig) -> Result<Self> {
        protofish3_proto::validate_config(&cfg.protofish).map_err(Error::Config)?;
        let endpoint = build_quinn_client(&cfg)?;
        Ok(Self {
            endpoint,
            cfg: Arc::new(cfg),
        })
    }

    pub fn local_addr(&self) -> std::io::Result<SocketAddr> {
        self.endpoint.local_addr()
    }

    /// Connects to a server, completes the protofish handshake, and returns
    /// the established `Connection` along with the split halves of the
    /// handshake chan.
    pub async fn connect(
        &self,
        addr: SocketAddr,
        server_name: &str,
        headers: HashMap<String, String>,
    ) -> Result<(Connection, ChanSender, ChanReceiver)> {
        let handshake_timeout = self.cfg.handshake_timeout;
        let pf = self.cfg.protofish.clone();

        let quic = self
            .endpoint
            .connect(addr, server_name)?
            .await
            .map_err(Error::from)?;

        let spawn = spawn_client(quic, pf);

        let (tx, rx) = oneshot::channel();
        spawn
            .handle
            .send(DriverCommand::OpenChan {
                headers,
                response: tx,
            })
            .await?;

        let ok = tokio::time::timeout(handshake_timeout, rx)
            .await
            .map_err(|_| Error::HandshakeTimeout)?
            .map_err(|_| Error::DriverGone)??;

        let chan = build_chan(spawn.handle.clone(), ok.chan_id, ok.rx);
        let (sender, receiver) = Chan { inner: chan.inner }.split();
        let conn = Connection::new(spawn.handle, spawn.accept_chan_rx);
        Ok((conn, sender, receiver))
    }

    pub fn quinn_endpoint(&self) -> &quinn::Endpoint {
        &self.endpoint
    }
}
