use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{Mutex, watch};

use crate::chan::{ChanReceiver, ChanSender};
use crate::connection::Connection;
use crate::endpoint::Client;
use crate::error::{Error, Result};

#[derive(Clone, Debug)]
pub struct ReconnectConfig {
    pub initial_backoff: Duration,
    pub max_backoff: Duration,
    pub backoff_multiplier: f64,
    pub max_retries: Option<usize>,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(30),
            backoff_multiplier: 1.5,
            max_retries: None,
        }
    }
}

struct ReconnectState {
    connection: Option<Connection>,
    handshake_sender: Option<ChanSender>,
    handshake_receiver: Option<ChanReceiver>,
    generation: u64,
}

/// A `Client` wrapper that transparently reconnects with exponential backoff
/// when the underlying connection is lost.
///
/// Each public operation that needs a live connection calls `ensure_connected`,
/// which either returns the cached `Connection` or runs the retry loop until
/// it succeeds (or `max_retries` is exhausted).
pub struct ReconnectingClient {
    client: Arc<Client>,
    server_addr: SocketAddr,
    server_name: String,
    headers: HashMap<String, String>,
    config: ReconnectConfig,
    state: Mutex<ReconnectState>,
    reconnect_tx: watch::Sender<u64>,
}

impl ReconnectingClient {
    pub async fn connect(
        client: Arc<Client>,
        server_addr: SocketAddr,
        server_name: impl Into<String>,
        headers: HashMap<String, String>,
        config: ReconnectConfig,
    ) -> Result<Self> {
        let (tx, _rx) = watch::channel(0u64);
        let this = Self {
            client,
            server_addr,
            server_name: server_name.into(),
            headers,
            config,
            state: Mutex::new(ReconnectState {
                connection: None,
                handshake_sender: None,
                handshake_receiver: None,
                generation: 0,
            }),
            reconnect_tx: tx,
        };
        this.ensure_connected().await?;
        Ok(this)
    }

    pub fn subscribe_reconnect(&self) -> watch::Receiver<u64> {
        self.reconnect_tx.subscribe()
    }

    pub async fn current_generation(&self) -> u64 {
        self.state.lock().await.generation
    }

    /// Take ownership of the current handshake chan halves. Returns `None`
    /// if they've already been taken for this generation. Callers can
    /// subscribe to `reconnect_tx` to be notified when a new generation is
    /// available.
    pub async fn take_handshake_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        self.ensure_connected().await?;
        let mut state = self.state.lock().await;
        let s = state
            .handshake_sender
            .take()
            .ok_or(Error::ChanClosed(protofish3_proto::ChanId(0)))?;
        let r = state.handshake_receiver.take().ok_or(Error::DriverGone)?;
        Ok((s, r))
    }

    /// Opens a new (non-handshake) chan; reconnects transparently on failure.
    pub async fn open_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        loop {
            self.ensure_connected().await?;
            let conn = {
                let state = self.state.lock().await;
                state.connection.clone()
            };
            if let Some(conn) = conn {
                match conn.open_chan().await {
                    Ok(pair) => return Ok(pair),
                    Err(err) if is_connection_lost(&err) => {
                        tracing::warn!(?err, "open_chan failed; reconnecting");
                        self.invalidate().await;
                    }
                    Err(err) => return Err(err),
                }
            }
        }
    }

    /// Accepts an incoming non-handshake chan; reconnects transparently if
    /// the connection drops.
    pub async fn accept_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        loop {
            self.ensure_connected().await?;
            let conn = {
                let state = self.state.lock().await;
                state.connection.clone()
            };
            if let Some(conn) = conn {
                match conn.accept_chan().await {
                    Ok(pair) => return Ok(pair),
                    Err(err) if is_connection_lost(&err) => {
                        tracing::warn!(?err, "accept_chan failed; reconnecting");
                        self.invalidate().await;
                    }
                    Err(err) => return Err(err),
                }
            }
        }
    }

    pub async fn close(&self, code: u64) {
        let state = self.state.lock().await;
        if let Some(conn) = state.connection.as_ref() {
            conn.close(code);
        }
    }

    /// Force-drops the cached connection (closing it with `code` if present)
    /// so the next operation reconnects from scratch. Use when the connection
    /// is suspected to be stale (e.g. requests time out while QUIC still
    /// considers it live).
    pub async fn reset(&self, code: u64) {
        let mut state = self.state.lock().await;
        if let Some(conn) = state.connection.as_ref() {
            conn.close(code);
        }
        tracing::debug!(generation = state.generation, "reset: dropping cached connection");
        state.connection = None;
        state.handshake_sender = None;
        state.handshake_receiver = None;
    }

    async fn invalidate(&self) {
        let mut state = self.state.lock().await;
        tracing::trace!(generation = state.generation, "invalidate: clearing cached connection");
        state.connection = None;
        state.handshake_sender = None;
        state.handshake_receiver = None;
    }

    async fn ensure_connected(&self) -> Result<()> {
        {
            let state = self.state.lock().await;
            if state.connection.is_some() {
                tracing::trace!(generation = state.generation, "ensure_connected: cached connection live");
                return Ok(());
            }
        }

        let mut backoff = self.config.initial_backoff;
        let mut retries = 0usize;
        loop {
            if let Some(max) = self.config.max_retries
                && retries > max
            {
                tracing::trace!(retries, "ensure_connected: max retries exceeded");
                return Err(Error::MaxRetriesExceeded);
            }

            tracing::trace!(retries, "ensure_connected: attempting client.connect");
            match self
                .client
                .connect(self.server_addr, &self.server_name, self.headers.clone())
                .await
            {
                Ok((conn, sender, receiver)) => {
                    let mut state = self.state.lock().await;
                    state.connection = Some(conn);
                    state.handshake_sender = Some(sender);
                    state.handshake_receiver = Some(receiver);
                    state.generation += 1;
                    tracing::trace!(generation = state.generation, "ensure_connected: reconnect succeeded");
                    let _ = self.reconnect_tx.send(state.generation);
                    return Ok(());
                }
                Err(err) => {
                    tracing::warn!(?err, retries, "reconnect attempt failed");
                    tokio::time::sleep(backoff).await;
                    retries += 1;
                    backoff = std::cmp::min(
                        Duration::from_secs_f64(
                            backoff.as_secs_f64() * self.config.backoff_multiplier,
                        ),
                        self.config.max_backoff,
                    );
                }
            }
        }
    }
}

fn is_connection_lost(err: &Error) -> bool {
    matches!(
        err,
        Error::ConnectionClosed(_)
            | Error::DriverGone
            | Error::Quic(_)
            | Error::Connect(_)
            | Error::Write(_)
            | Error::Read(_)
    )
}
