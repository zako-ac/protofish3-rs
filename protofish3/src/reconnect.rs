use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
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
    /// Number of independent connections to keep open and round-robin requests
    /// across. `1` (the default) preserves the historical single-connection
    /// behaviour. Values > 1 give transparent connection pooling: a request is
    /// issued against one pooled connection, and if that connection is lost it is
    /// reconnected in place while the other pooled connections keep serving, so a
    /// single wedged peer can never take down the whole client.
    pub pool_size: usize,
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            initial_backoff: Duration::from_millis(500),
            max_backoff: Duration::from_secs(30),
            backoff_multiplier: 1.5,
            max_retries: None,
            pool_size: 1,
        }
    }
}

/// Per-connection slot inside the pool. Each slot owns an independent
/// `Connection` plus its handshake chan halves and a monotonically increasing
/// generation counter, so a slot can be torn down and reconnected without
/// disturbing its siblings.
struct SlotState {
    connection: Option<Connection>,
    handshake_sender: Option<ChanSender>,
    handshake_receiver: Option<ChanReceiver>,
    generation: u64,
}

impl SlotState {
    fn new() -> Self {
        Self {
            connection: None,
            handshake_sender: None,
            handshake_receiver: None,
            generation: 0,
        }
    }
}

/// A `Client` wrapper that transparently reconnects with exponential backoff
/// when the underlying connection is lost, and (when `ReconnectConfig::pool_size`
/// > 1) keeps a pool of independent connections that requests round-robin across.
pub struct ReconnectingClient {
    client: Arc<Client>,
    server_addr: SocketAddr,
    server_name: String,
    headers: HashMap<String, String>,
    config: ReconnectConfig,
    slots: Mutex<Vec<SlotState>>,
    cursor: AtomicUsize,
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
        let pool_size = config.pool_size.max(1);
        let this = Self {
            client,
            server_addr,
            server_name: server_name.into(),
            headers,
            config: ReconnectConfig {
                pool_size,
                ..config
            },
            slots: Mutex::new((0..pool_size).map(|_| SlotState::new()).collect()),
            cursor: AtomicUsize::new(0),
            reconnect_tx: tx,
        };
        // Bring every pooled connection up front so the pool is warm.
        for i in 0..pool_size {
            this.ensure_connected(i).await?;
        }
        Ok(this)
    }

    pub fn subscribe_reconnect(&self) -> watch::Receiver<u64> {
        self.reconnect_tx.subscribe()
    }

    /// Highest generation seen across the pool (primary slot when pooling is off).
    pub async fn current_generation(&self) -> u64 {
        let slots = self.slots.lock().await;
        slots.iter().map(|s| s.generation).max().unwrap_or(0)
    }

    /// Take ownership of the handshake chan halves of the primary (first) pooled
    /// connection. With pooling, only the primary connection's handshake is
    /// surfaced; the handshake chans of secondary connections are kept internally
    /// so their extra channels stay usable for open_chan/accept_chan traffic.
    pub async fn take_handshake_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        self.ensure_connected(0).await?;
        let mut slots = self.slots.lock().await;
        let s = &mut slots[0];
        let sender = s
            .handshake_sender
            .take()
            .ok_or(Error::ChanClosed(protofish3_proto::ChanId(0)))?;
        let receiver = s.handshake_receiver.take().ok_or(Error::DriverGone)?;
        Ok((sender, receiver))
    }

    /// Opens a new (non-handshake) chan on the next pooled connection in round-robin
    /// order; reconnects that slot transparently on failure before moving on.
    pub async fn open_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        let n = self.config.pool_size.max(1);
        for _ in 0..n {
            let idx = self.next_slot();
            self.ensure_connected(idx).await?;
            let conn = {
                let slots = self.slots.lock().await;
                slots[idx].connection.clone()
            };
            if let Some(conn) = conn {
                match conn.open_chan().await {
                    Ok(pair) => return Ok(pair),
                    Err(err) if is_connection_lost(&err) => {
                        tracing::warn!(slot = idx, ?err, "open_chan failed; reconnecting slot");
                        self.invalidate(idx).await;
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        Err(Error::DriverGone)
    }

    /// Accepts an incoming non-handshake chan, round-robining across the pool.
    pub async fn accept_chan(&self) -> Result<(ChanSender, ChanReceiver)> {
        let n = self.config.pool_size.max(1);
        for _ in 0..n {
            let idx = self.next_slot();
            self.ensure_connected(idx).await?;
            let conn = {
                let slots = self.slots.lock().await;
                slots[idx].connection.clone()
            };
            if let Some(conn) = conn {
                match conn.accept_chan().await {
                    Ok(pair) => return Ok(pair),
                    Err(err) if is_connection_lost(&err) => {
                        tracing::warn!(slot = idx, ?err, "accept_chan failed; reconnecting slot");
                        self.invalidate(idx).await;
                    }
                    Err(err) => return Err(err),
                }
            }
        }
        Err(Error::DriverGone)
    }

    pub async fn close(&self, code: u64) {
        let slots = self.slots.lock().await;
        for slot in slots.iter() {
            if let Some(conn) = slot.connection.as_ref() {
                conn.close(code);
            }
        }
    }

    /// Force-drops all cached connections (closing each with `code` if present) so
    /// the next operation reconnects from scratch. Use when the connections are
    /// suspected to be stale (e.g. requests time out while QUIC still considers
    /// them live).
    pub async fn reset(&self, code: u64) {
        let mut slots = self.slots.lock().await;
        for slot in slots.iter_mut() {
            if let Some(conn) = slot.connection.as_ref() {
                conn.close(code);
            }
            tracing::debug!(generation = slot.generation, "reset: dropping cached connection");
            slot.connection = None;
            slot.handshake_sender = None;
            slot.handshake_receiver = None;
        }
    }

    fn next_slot(&self) -> usize {
        let n = self.config.pool_size.max(1);
        self.cursor.fetch_add(1, Ordering::Relaxed) % n
    }

    async fn invalidate(&self, idx: usize) {
        let mut slots = self.slots.lock().await;
        let slot = &mut slots[idx];
        tracing::trace!(slot = idx, generation = slot.generation, "invalidate: clearing cached connection");
        slot.connection = None;
        slot.handshake_sender = None;
        slot.handshake_receiver = None;
    }

    async fn ensure_connected(&self, idx: usize) -> Result<()> {
        {
            let slots = self.slots.lock().await;
            if slots[idx].connection.is_some() {
                tracing::trace!(slot = idx, "ensure_connected: cached connection live");
                return Ok(());
            }
        }

        let mut backoff = self.config.initial_backoff;
        let mut retries = 0usize;
        loop {
            if let Some(max) = self.config.max_retries
                && retries > max
            {
                tracing::trace!(slot = idx, retries, "ensure_connected: max retries exceeded");
                return Err(Error::MaxRetriesExceeded);
            }

            tracing::trace!(slot = idx, retries, "ensure_connected: attempting client.connect");
            match self
                .client
                .connect(self.server_addr, &self.server_name, self.headers.clone())
                .await
            {
                Ok((conn, sender, receiver)) => {
                    let mut slots = self.slots.lock().await;
                    let slot = &mut slots[idx];
                    slot.connection = Some(conn);
                    slot.handshake_sender = Some(sender);
                    slot.handshake_receiver = Some(receiver);
                    slot.generation += 1;
                    tracing::trace!(slot = idx, generation = slot.generation, "ensure_connected: reconnect succeeded");
                    let _ = self.reconnect_tx.send(slot.generation);
                    return Ok(());
                }
                Err(err) => {
                    tracing::warn!(slot = idx, ?err, retries, "reconnect attempt failed");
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
