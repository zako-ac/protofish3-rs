use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::Ordering;

use protofish3_proto::{SequenceNumber, XferMode};
use tokio::sync::oneshot;

use crate::chan::{ChanInner, ChanReceiver};
use crate::connection::command::{DriverCommand, XferEvent};
use crate::error::{Error, Result};

// ─── SendXfer ────────────────────────────────────────────────────────────────

/// Outbound transfer handle. Sending blocks transparently when credits are
/// exhausted; the driver wakes the future once the peer issues a credit update.
pub struct SendXfer {
    inner: Arc<ChanInner>,
    mode: XferMode,
    ended: bool,
}

impl SendXfer {
    pub(crate) fn new(inner: Arc<ChanInner>, mode: XferMode) -> Self {
        Self {
            inner,
            mode,
            ended: false,
        }
    }

    pub fn mode(&self) -> XferMode {
        self.mode
    }

    /// Sends a chunk on this xfer. Awaits credits if the sender is currently
    /// drained.
    pub async fn send(&mut self, data: Vec<u8>) -> Result<()> {
        loop {
            let (tx, rx) = oneshot::channel();
            self.inner
                .handle
                .send(DriverCommand::SendXferData {
                    chan_id: self.inner.id,
                    data: data.clone(),
                    response: tx,
                })
                .await?;
            match rx.await.map_err(|_| Error::DriverGone)? {
                Ok(()) => return Ok(()),
                Err(Error::Proto(protofish3_proto::Error::ProtocolViolation(msg)))
                    if msg.contains("no credits") =>
                {
                    tracing::trace!(chan_id = ?self.inner.id, "SendXfer::send: waiting for credits");
                    self.wait_for_credits().await?;
                }
                Err(err) => return Err(err),
            }
        }
    }

    async fn wait_for_credits(&mut self) -> Result<()> {
        let mut xfer_rx = self.inner.xfer_rx.lock().await;
        loop {
            match xfer_rx.recv().await {
                Some(XferEvent::CreditsGranted(n)) => {
                    tracing::trace!(chan_id = ?self.inner.id, granted = n, "wait_for_credits: resumed");
                    return Ok(());
                }
                Some(_) => continue,
                None => {
                    tracing::trace!(chan_id = ?self.inner.id, "wait_for_credits: xfer_rx closed");
                    return Err(Error::ChanClosed(self.inner.id));
                }
            }
        }
    }

    /// Ends the transfer and waits for the peer's end-acknowledgement.
    pub async fn end(mut self) -> Result<()> {
        self.end_inner().await
    }

    async fn end_inner(&mut self) -> Result<()> {
        if self.ended {
            return Ok(());
        }
        self.ended = true;
        tracing::trace!(chan_id = ?self.inner.id, "SendXfer::end: requesting EndXfer");
        let (tx, rx) = oneshot::channel();
        self.inner
            .handle
            .send(DriverCommand::EndXfer {
                chan_id: self.inner.id,
                response: tx,
            })
            .await?;
        rx.await.map_err(|_| Error::DriverGone)??;

        // Wait for XferEndAcked or peer-side XferRecvEnded.
        let mut xfer_rx = self.inner.xfer_rx.lock().await;
        loop {
            match xfer_rx.recv().await {
                Some(XferEvent::EndAcked) => {
                    tracing::trace!(chan_id = ?self.inner.id, "SendXfer::end: received EndAcked");
                    break;
                }
                Some(XferEvent::RecvEnded) => {
                    tracing::trace!(chan_id = ?self.inner.id, "SendXfer::end: received RecvEnded (peer aborted)");
                    break;
                }
                Some(_) => continue,
                None => {
                    tracing::trace!(chan_id = ?self.inner.id, "SendXfer::end: xfer_rx closed");
                    return Err(Error::ChanClosed(self.inner.id));
                }
            }
        }
        self.inner
            .xfer_active_send
            .store(false, Ordering::Release);
        Ok(())
    }
}

impl Drop for SendXfer {
    fn drop(&mut self) {
        let inner = self.inner.clone();
        if !self.ended {
            let (tx, _rx) = oneshot::channel();
            let _ = inner.handle.try_send(DriverCommand::EndXfer {
                chan_id: inner.id,
                response: tx,
            });
        }
        inner.xfer_active_send.store(false, Ordering::Release);
    }
}

// ─── XferRecv ────────────────────────────────────────────────────────────────

/// Return value of [`ChanReceiver::accept_xfer`]. Carries the appropriate
/// stream type for the negotiated transfer mode.
pub enum XferRecv<'a> {
    /// For [`XferMode::Rel`] or [`XferMode::Unrel`]: a single ordered/unordered
    /// stream depending on mode.
    Single(RecvXfer<'a>),
    /// For [`XferMode::Dual`]: an unreliable (arrival-order) stream and a
    /// reliable (sequence-order) stream running in parallel.
    Dual(DualRecvXfer<'a>),
}

// ─── RecvXfer ────────────────────────────────────────────────────────────────

/// Inbound transfer handle for `Rel` and `Unrel` modes. Automatically grants
/// credits as chunks are consumed.
pub struct RecvXfer<'a> {
    inner: Arc<ChanInner>,
    mode: XferMode,
    finished: bool,
    _borrow: std::marker::PhantomData<&'a mut ChanReceiver>,
}

impl<'a> RecvXfer<'a> {
    pub(crate) fn new(inner: Arc<ChanInner>, _chan: &'a mut ChanReceiver, mode: XferMode) -> Self {
        Self {
            inner,
            mode,
            finished: false,
            _borrow: std::marker::PhantomData,
        }
    }

    pub fn mode(&self) -> XferMode {
        self.mode
    }

    /// Receives the next chunk; returns `None` when the transfer ends.
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        if self.finished {
            return None;
        }
        let mut xfer_rx = self.inner.xfer_rx.lock().await;
        loop {
            match xfer_rx.recv().await {
                Some(XferEvent::Data { data, .. }) => {
                    drop(xfer_rx);
                    let _ = self.grant_one().await;
                    return Some(data);
                }
                Some(XferEvent::Ended) | Some(XferEvent::RecvEnded) => {
                    self.finished = true;
                    return None;
                }
                Some(_) => continue,
                None => return None,
            }
        }
    }

    async fn grant_one(&self) -> Result<()> {
        let (tx, rx) = oneshot::channel();
        self.inner
            .handle
            .send(DriverCommand::GrantCredits {
                chan_id: self.inner.id,
                credits: 1,
                response: tx,
            })
            .await?;
        rx.await.map_err(|_| Error::DriverGone)?
    }

    /// Ends the receive side early (sends `XferRecvEnd`).
    pub async fn end(mut self) -> Result<()> {
        self.finished = true;
        let (tx, rx) = oneshot::channel();
        self.inner
            .handle
            .send(DriverCommand::RecvEndXfer {
                chan_id: self.inner.id,
                response: tx,
            })
            .await?;
        rx.await.map_err(|_| Error::DriverGone)??;
        self.inner
            .xfer_active_recv
            .store(false, Ordering::Release);
        Ok(())
    }
}

impl<'a> Drop for RecvXfer<'a> {
    fn drop(&mut self) {
        self.inner
            .xfer_active_recv
            .store(false, Ordering::Release);
    }
}

// ─── DualRecvXfer ────────────────────────────────────────────────────────────

/// Inbound transfer handle for [`XferMode::Dual`].
///
/// Provides two independent streams:
/// - [`DualRecvXfer::unrel`] — chunks delivered in **arrival order** as each
///   datagram lands, before gaps are filled.
/// - [`DualRecvXfer::rel`] — chunks delivered in **sequence order** once all
///   preceding chunks have arrived (via retransmission if necessary).
///
/// Both streams yield `None` when the transfer ends.
pub struct DualRecvXfer<'a> {
    /// Unreliable half — arrival-order delivery.
    pub unrel: UnrelStream,
    /// Reliable half — sequence-order delivery.
    pub rel: RelStream,
    inner: Arc<ChanInner>,
    _borrow: std::marker::PhantomData<&'a mut ChanReceiver>,
}

impl<'a> DualRecvXfer<'a> {
    pub(crate) fn new(
        inner: Arc<ChanInner>,
        _chan: &'a mut ChanReceiver,
        unrel: UnrelStream,
        rel: RelStream,
    ) -> Self {
        Self {
            unrel,
            rel,
            inner,
            _borrow: std::marker::PhantomData,
        }
    }
}

impl<'a> Drop for DualRecvXfer<'a> {
    fn drop(&mut self) {
        self.inner
            .xfer_active_recv
            .store(false, Ordering::Release);
    }
}

// ─── UnrelStream ─────────────────────────────────────────────────────────────

/// Unreliable half of a [`DualRecvXfer`]. Delivers chunks in **arrival order**
/// — the order datagrams land on the wire, which may differ from the sender's
/// sequence order.
///
/// Each unique chunk (by sequence number) is delivered exactly once, even if
/// the underlying datagram was retransmitted. Returns `None` when the transfer
/// ends.
pub struct UnrelStream {
    rx: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
}

impl UnrelStream {
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        self.rx.recv().await
    }
}

// ─── RelStream ───────────────────────────────────────────────────────────────

/// Reliable half of a [`DualRecvXfer`]. Delivers chunks in **sequence order**,
/// blocking until gaps are filled by retransmission. Returns `None` when all
/// chunks up to the final sequence number have been delivered.
pub struct RelStream {
    rx: tokio::sync::mpsc::UnboundedReceiver<Vec<u8>>,
}

impl RelStream {
    pub async fn recv(&mut self) -> Option<Vec<u8>> {
        self.rx.recv().await
    }
}

// ─── Dual fanout task ─────────────────────────────────────────────────────────

/// Spawned when a `Dual`-mode inbound transfer is accepted.
///
/// Reads raw `XferEvent`s from the shared channel and fans them out:
/// - Every new chunk → `unrel_tx` immediately (arrival order).
/// - Every new chunk → inserted into an ordered buffer; contiguous prefix is
///   drained to `rel_tx` (sequence order).
/// - On `XferEvent::Ended` all remaining buffered chunks are flushed in order.
pub(crate) fn spawn_dual_fanout(
    inner: Arc<ChanInner>,
) -> (UnrelStream, RelStream) {
    let (unrel_tx, unrel_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();
    let (rel_tx, rel_rx) = tokio::sync::mpsc::unbounded_channel::<Vec<u8>>();

    tokio::spawn(dual_fanout_task(inner, unrel_tx, rel_tx));

    (UnrelStream { rx: unrel_rx }, RelStream { rx: rel_rx })
}

async fn dual_fanout_task(
    inner: Arc<ChanInner>,
    unrel_tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
    rel_tx: tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
) {
    tracing::trace!(chan_id = ?inner.id, "dual_fanout_task: started");
    // Ordered buffer: seq → data, drained to rel_tx as the contiguous prefix advances.
    let mut rel_buf: BTreeMap<SequenceNumber, Vec<u8>> = BTreeMap::new();
    // Next sequence number we need to deliver to rel.
    let mut next_seq = SequenceNumber::FIRST;

    // Hold the xfer_rx lock for the entire transfer lifetime. This is safe
    // because SendXfer and RecvXfer are never concurrent on the same chan.
    let mut xfer_rx = inner.xfer_rx.lock().await;

    loop {
        match xfer_rx.recv().await {
            Some(XferEvent::Data { seq, data }) => {
                tracing::trace!(chan_id = ?inner.id, ?seq, "dual_fanout: Data");
                // Grant one credit back to the sender (fire-and-forget).
                let (credit_tx, _) = oneshot::channel();
                let _ = inner.handle.try_send(DriverCommand::GrantCredits {
                    chan_id: inner.id,
                    credits: 1,
                    response: credit_tx,
                });

                // Unrel: deliver immediately in arrival order.
                // Stop sending if the receiver has been dropped.
                let unrel_alive = unrel_tx.send(data.clone()).is_ok();

                // Rel: buffer and drain contiguous prefix.
                rel_buf.insert(seq, data);
                drain_contiguous(&mut rel_buf, &mut next_seq, &rel_tx);

                // If both consumers are gone, no point continuing.
                if !unrel_alive && rel_tx.is_closed() {
                    break;
                }
            }
            Some(XferEvent::Ended) | Some(XferEvent::RecvEnded) | None => {
                tracing::trace!(chan_id = ?inner.id, "dual_fanout: end reached");
                // Transfer complete: flush all remaining buffered chunks in order.
                drain_all_ordered(&mut rel_buf, next_seq, &rel_tx);
                break;
            }
            Some(_) => continue,
        }
    }
    // Dropping unrel_tx and rel_tx here closes the streams for consumers.
}

/// Drain the contiguous prefix of `buf` starting at `next_seq` into `tx`,
/// advancing `next_seq` for each chunk delivered.
fn drain_contiguous(
    buf: &mut BTreeMap<SequenceNumber, Vec<u8>>,
    next_seq: &mut SequenceNumber,
    tx: &tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
) {
    loop {
        match buf.remove(next_seq) {
            Some(data) => {
                let _ = tx.send(data);
                *next_seq = next_seq.next();
            }
            None => break,
        }
    }
}

/// Drain all remaining entries in `buf` in sequence order into `tx`.
fn drain_all_ordered(
    buf: &mut BTreeMap<SequenceNumber, Vec<u8>>,
    mut next_seq: SequenceNumber,
    tx: &tokio::sync::mpsc::UnboundedSender<Vec<u8>>,
) {
    // Drain whatever contiguous prefix is left first.
    loop {
        match buf.remove(&next_seq) {
            Some(data) => {
                let _ = tx.send(data);
                next_seq = next_seq.next();
            }
            None => break,
        }
    }
    // If any non-contiguous chunks remain (shouldn't happen after fpv_complete,
    // but flush them in order as a safeguard).
    for (_, data) in std::mem::take(buf) {
        let _ = tx.send(data);
    }
}
