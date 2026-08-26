use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use protofish3_proto::error::CLOSE_CODE_HANDSHAKE_REJECTED;
use protofish3_proto::transport::{TransportCmd, TransportEvent};
use protofish3_proto::{AppEvent, ChanId, Conn, ProtofishConfig, Role, StreamId};
use tokio::sync::{Mutex, mpsc, oneshot};

use crate::chan::{Chan, ChanInner};
use crate::connection::command::{
    ChanRxHalves, ChanSinks, DriverCommand, OpenChanOk, XferEvent, chan_channels,
};
use crate::error::{Error, Result};

const STREAM_READ_CHUNK: usize = 16 * 1024;

/// Data read from a quinn::RecvStream, forwarded to the driver from a per-stream pump task.
pub(crate) struct StreamRead {
    pub stream_id: StreamId,
    pub data: Option<Bytes>, // None => stream finished/reset
    pub code: Option<u64>,
}

/// A write unit forwarded from the driver to a per-stream writer task. Spawning a
/// dedicated writer task per stream keeps the connection driver free of blocking
/// QUIC writes: a stream whose peer stops reading (flow-control closed) used to
/// freeze the *entire* connection's driver (no keepalive, no other channels, no
/// datagram reads) — the observed "stalled" taphub symptom. With per-stream tasks,
/// a wedged stream self-resets after `STREAM_WRITE_TIMEOUT` and nothing else blocks.
pub(crate) struct StreamWriteMsg {
    pub data: Option<Bytes>, // Some => payload to write
    pub fin: bool,           // finish (half-close) the stream after any data
    pub code: Option<u64>,   // Some => reset the stream with this error code
}

/// Upper bound on a single stream write. If a peer stops reading long enough that
/// a stream write cannot make progress, the stream is reset so the connection and
/// every sibling channel keep running (stall-free) instead of wedging forever.
const STREAM_WRITE_TIMEOUT: Duration = Duration::from_secs(15);

/// Shared state visible to API handles. Cheap to clone (Arc).
pub(crate) struct DriverHandle {
    pub cmd_tx: mpsc::Sender<DriverCommand>,
    pub remote_addr: std::net::SocketAddr,
    pub role: Role,
    pub closed: tokio::sync::watch::Receiver<Option<u64>>,
}

impl DriverHandle {
    pub async fn send(&self, cmd: DriverCommand) -> Result<()> {
        self.cmd_tx.send(cmd).await.map_err(|_| Error::DriverGone)
    }

    pub fn try_send(&self, cmd: DriverCommand) -> Result<()> {
        self.cmd_tx.try_send(cmd).map_err(|e| match e {
            mpsc::error::TrySendError::Closed(_) => Error::DriverGone,
            mpsc::error::TrySendError::Full(_) => Error::DriverGone,
        })
    }
}

pub(crate) struct AcceptChanRx {
    pub rx: Mutex<mpsc::UnboundedReceiver<(ChanId, ChanRxHalves)>>,
}

pub(crate) type ServerHandshakeBundle = (ChanId, HashMap<String, String>, ChanRxHalves);

pub(crate) struct ServerHandshakeRx {
    pub rx: oneshot::Receiver<ServerHandshakeBundle>,
}

pub(crate) struct DriverSpawn {
    pub handle: Arc<DriverHandle>,
    pub accept_chan_rx: Arc<AcceptChanRx>,
}

/// Tracks an in-flight client OpenChan whose handshake response we still owe.
struct PendingHandshakeOpen {
    response: oneshot::Sender<Result<OpenChanOk>>,
}

struct Driver {
    proto: Conn,
    quic: quinn::Connection,
    role: Role,
    #[allow(dead_code)]
    cfg: ProtofishConfig,

    writers: HashMap<StreamId, mpsc::UnboundedSender<StreamWriteMsg>>,
    chans: HashMap<ChanId, ChanSinks>,
    /// rx halves stashed until the handshake completes (client first chan)
    /// or until the server-side handshake request is consumed.
    pending_rx: HashMap<ChanId, ChanRxHalves>,

    cmd_rx: mpsc::Receiver<DriverCommand>,
    stream_data_rx: mpsc::UnboundedReceiver<StreamRead>,
    stream_data_tx: mpsc::UnboundedSender<StreamRead>,

    accept_chan_tx: mpsc::UnboundedSender<(ChanId, ChanRxHalves)>,
    server_handshake_tx: Option<oneshot::Sender<ServerHandshakeBundle>>,
    pending_handshake_open: Option<PendingHandshakeOpen>,

    closed_tx: tokio::sync::watch::Sender<Option<u64>>,
    // Liveness is enforced at the QUIC layer (max_idle_timeout + keep_alive_interval,
    // wired in `build_transport`). The driver no longer tracks a passive
    // application-level idle timeout: doing so tore down transport-healthy
    // connections whenever the peer was QUIC-alive but app-quiet.
    keepalive_interval: Option<Duration>,
}

pub(crate) fn spawn_server(
    quic: quinn::Connection,
    cfg: ProtofishConfig,
) -> (DriverSpawn, ServerHandshakeRx) {
    let (cmd_tx, cmd_rx) = mpsc::channel(128);
    let (accept_chan_tx, accept_chan_rx) = mpsc::unbounded_channel();
    let (handshake_tx, handshake_rx) = oneshot::channel();
    let (stream_data_tx, stream_data_rx) = mpsc::unbounded_channel();
    let (closed_tx, closed_rx) = tokio::sync::watch::channel(None);

    let handle = Arc::new(DriverHandle {
        cmd_tx,
        remote_addr: quic.remote_address(),
        role: Role::Server,
        closed: closed_rx,
    });

    let ka_interval = cfg.keepalive_interval;
    let proto = Conn::new(Role::Server, cfg.clone());

    let driver = Driver {
        proto,
        quic,
        role: Role::Server,
        cfg,
        writers: HashMap::new(),
        chans: HashMap::new(),
        pending_rx: HashMap::new(),
        cmd_rx,
        stream_data_rx,
        stream_data_tx,
        accept_chan_tx,
        server_handshake_tx: Some(handshake_tx),
        pending_handshake_open: None,
        closed_tx,
        keepalive_interval: ka_interval,
    };
    tokio::spawn(driver.run());

    (
        DriverSpawn {
            handle,
            accept_chan_rx: Arc::new(AcceptChanRx {
                rx: Mutex::new(accept_chan_rx),
            }),
        },
        ServerHandshakeRx { rx: handshake_rx },
    )
}

pub(crate) fn spawn_client(quic: quinn::Connection, cfg: ProtofishConfig) -> DriverSpawn {
    let (cmd_tx, cmd_rx) = mpsc::channel(128);
    let (accept_chan_tx, accept_chan_rx) = mpsc::unbounded_channel();
    let (stream_data_tx, stream_data_rx) = mpsc::unbounded_channel();
    let (closed_tx, closed_rx) = tokio::sync::watch::channel(None);

    let handle = Arc::new(DriverHandle {
        cmd_tx,
        remote_addr: quic.remote_address(),
        role: Role::Client,
        closed: closed_rx,
    });

    let ka_interval = cfg.keepalive_interval;
    let proto = Conn::new(Role::Client, cfg.clone());

    let driver = Driver {
        proto,
        quic,
        role: Role::Client,
        cfg,
        writers: HashMap::new(),
        chans: HashMap::new(),
        pending_rx: HashMap::new(),
        cmd_rx,
        stream_data_rx,
        stream_data_tx,
        accept_chan_tx,
        server_handshake_tx: None,
        pending_handshake_open: None,
        closed_tx,
        keepalive_interval: ka_interval,
    };
    tokio::spawn(driver.run());

    DriverSpawn {
        handle,
        accept_chan_rx: Arc::new(AcceptChanRx {
            rx: Mutex::new(accept_chan_rx),
        }),
    }
}

impl Driver {
    async fn run(mut self) {
        let result = self.run_loop().await;
        match &result {
            Ok(_) => tracing::debug!("driver exited cleanly"),
            Err(err) => tracing::debug!(?err, "driver exiting with error"),
        }
        if let Some(p) = self.pending_handshake_open.take() {
            let err = match &result {
                Err(Error::ConnectionClosed(c)) if *c == CLOSE_CODE_HANDSHAKE_REJECTED => {
                    Error::HandshakeRejected
                }
                Err(e) => clone_terminal_error(e),
                Ok(_) => Error::DriverGone,
            };
            let _ = p.response.send(Err(err));
        }
        let code = match &result {
            Err(Error::ConnectionClosed(c)) => Some(*c),
            _ => Some(0),
        };
        let _ = self.closed_tx.send(code);
    }

    async fn run_loop(&mut self) -> Result<()> {
        let mut keepalive = self.keepalive_interval.map(tokio::time::interval);
        loop {
            tokio::select! {
                cmd = self.cmd_rx.recv() => {
                    match cmd {
                        Some(cmd) => self.apply_command(cmd).await?,
                        None => {
                            self.proto.close_normal();
                            self.flush_proto().await?;
                            return Ok(());
                        }
                    }
                }
                Some(rd) = self.stream_data_rx.recv() => {
                    self.handle_stream_read(rd)?;
                }
                dg = self.quic.read_datagram() => {
                    match dg {
                        Ok(bytes) => {
                            let now = Instant::now();
                            self.proto.handle_transport_event(
                                now,
                                TransportEvent::DatagramReceived { data: bytes.as_ref() },
                            )?;
                        }
                        Err(err) => return Err(translate_quic_error(err)),
                    }
                }
                bi = self.quic.accept_bi() => {
                    match bi {
                        Ok((send, recv)) => {
                            self.register_inbound_stream(send, recv);
                        }
                        Err(err) => return Err(translate_quic_error(err)),
                    }
                }
                err = self.quic.closed() => {
                    // Peer (or our own quic.close()) terminated the connection.
                    // accept_bi/read_datagram don't always wake on close when
                    // there's no in-flight traffic, so watch closed() explicitly.
                    return Err(translate_quic_error(err));
                }
                _ = tick_or_pending(keepalive.as_mut()) => {
                    // Emit an application-level keepalive ping. We do NOT enforce a
                    // passive idle timeout here: liveness (including detecting a lost
                    // peer) is owned by QUIC's max_idle_timeout, which observes the
                    // transport-level PINGs that this driver never sees. Closing on
                    // app-level quiet would tear down healthy connections whenever the
                    // peer is QUIC-alive but sending no application traffic.
                    let _ = self.proto.handle_timeout(Instant::now());
                }
            }
            self.flush_proto().await?;
            if self.closed_tx.borrow().is_some() {
                return Ok(());
            }
        }
    }

    fn handle_stream_read(&mut self, rd: StreamRead) -> Result<()> {
        let now = Instant::now();
        match rd.data {
            Some(bytes) => {
                self.proto.handle_transport_event(
                    now,
                    TransportEvent::StreamReadable {
                        id: rd.stream_id,
                        data: bytes.as_ref(),
                    },
                )?;
            }
            None => {
                self.proto.handle_transport_event(
                    now,
                    TransportEvent::StreamClosed {
                        id: rd.stream_id,
                        code: rd.code.unwrap_or(0),
                    },
                )?;
                self.writers.remove(&rd.stream_id);
            }
        }
        Ok(())
    }

    fn insert_writer(&mut self, id: StreamId, send: quinn::SendStream) {
        let (tx, rx) = mpsc::unbounded_channel();
        spawn_write_pump(id, send, rx);
        self.writers.insert(id, tx);
    }

    fn register_inbound_stream(&mut self, send: quinn::SendStream, recv: quinn::RecvStream) {
        let id = StreamId(u64::from(send.id()));
        self.insert_writer(id, send);
        spawn_read_pump(id, recv, self.stream_data_tx.clone());
        let now = Instant::now();
        if let Err(err) = self
            .proto
            .handle_transport_event(now, TransportEvent::BiStreamOpened { id })
        {
            tracing::error!(?err, "proto rejected BiStreamOpened");
        }
    }

    async fn apply_command(&mut self, cmd: DriverCommand) -> Result<()> {
        match cmd {
            DriverCommand::OpenChan { headers, response } => {
                tracing::trace!(role = ?self.role, headers_n = headers.len(), "cmd: OpenChan");
                let was_handshake_open = self.proto.handshake_chan().is_none();
                match self.proto.open_chan(headers) {
                    Ok(chan_id) => {
                        let (sinks, rx) = chan_channels();
                        self.chans.insert(chan_id, sinks);
                        if was_handshake_open {
                            // First chan: defer response until HandshakeCompleted.
                            self.pending_rx.insert(chan_id, rx);
                            self.pending_handshake_open = Some(PendingHandshakeOpen { response });
                        } else {
                            let _ = response.send(Ok(OpenChanOk { chan_id, rx }));
                        }
                    }
                    Err(err) => {
                        let _ = response.send(Err(err.into()));
                    }
                }
            }
            DriverCommand::AcceptHandshake {
                chan_id,
                accept,
                headers,
                response,
            } => {
                tracing::trace!(role = ?self.role, ?chan_id, accept, "cmd: AcceptHandshake");
                let r = self.proto.accept_handshake(chan_id, accept, headers);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::SendMsg {
                chan_id,
                data,
                response,
            } => {
                tracing::trace!(role = ?self.role, ?chan_id, len = data.len(), "cmd: SendMsg");
                let r = self.proto.send_msg(chan_id, data);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::StartXfer {
                chan_id,
                mode,
                response,
            } => {
                tracing::trace!(role = ?self.role, ?chan_id, ?mode, "cmd: StartXfer");
                let r = self.proto.start_xfer(chan_id, mode);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::SendXferData {
                chan_id,
                data,
                response,
            } => {
                tracing::trace!(role = ?self.role, ?chan_id, len = data.len(), "cmd: SendXferData");
                let r = self.proto.send_xfer_data(chan_id, data);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::EndXfer { chan_id, response } => {
                tracing::trace!(role = ?self.role, ?chan_id, "cmd: EndXfer");
                let r = self.proto.end_xfer(chan_id);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::RecvEndXfer { chan_id, response } => {
                tracing::trace!(role = ?self.role, ?chan_id, "cmd: RecvEndXfer");
                let r = self.proto.recv_end_xfer(chan_id);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::GrantCredits {
                chan_id,
                credits,
                response,
            } => {
                tracing::trace!(role = ?self.role, ?chan_id, credits, "cmd: GrantCredits");
                let r = self.proto.grant_credits(chan_id, credits);
                let _ = response.send(r.map_err(Into::into));
            }
            DriverCommand::Close { code } => {
                tracing::trace!(role = ?self.role, code, "cmd: Close");
                self.proto.close(code);
            }
        }
        Ok(())
    }

    async fn flush_proto(&mut self) -> Result<()> {
        while let Some(tcmd) = self.proto.poll_transport() {
            self.execute_transport_cmd(tcmd).await?;
        }
        while let Some(ev) = self.proto.poll_app_event() {
            self.dispatch_app_event(ev);
        }
        Ok(())
    }

    async fn execute_transport_cmd(&mut self, cmd: TransportCmd) -> Result<()> {
        match cmd {
            TransportCmd::OpenBiStream { id } => {
                tracing::trace!(role = ?self.role, ?id, "tcmd: OpenBiStream");
                let (send, recv) = self.quic.open_bi().await?;
                let actual = StreamId(u64::from(send.id()));
                if actual != id {
                    return Err(Error::StreamIdMismatch {
                        expected: id,
                        got: actual,
                    });
                }
                self.insert_writer(id, send);
                spawn_read_pump(id, recv, self.stream_data_tx.clone());
            }
            TransportCmd::WriteStream { id, data, fin } => {
                tracing::trace!(role = ?self.role, ?id, len = data.len(), fin, "tcmd: WriteStream");
                if let Some(tx) = self.writers.get(&id) {
                    // Unbounded: the driver never blocks here even if the peer is
                    // slow. A wedged peer is handled by the writer task's own
                    // STREAM_WRITE_TIMEOUT reset, not by stalling the driver.
                    let _ = tx.send(StreamWriteMsg { data: Some(data.into()), fin, code: None });
                } else {
                    tracing::warn!(?id, "WriteStream on unknown stream");
                }
            }
            TransportCmd::CloseStream { id, code } => {
                tracing::trace!(role = ?self.role, ?id, code, "tcmd: CloseStream");
                if let Some(tx) = self.writers.remove(&id) {
                    let _ = tx.send(StreamWriteMsg { data: None, fin: false, code: Some(code) });
                }
            }
            TransportCmd::WriteDatagram { data } => {
                tracing::trace!(role = ?self.role, len = data.len(), "tcmd: WriteDatagram");
                if let Err(e) = self.quic.send_datagram(Bytes::from(data)) {
                    // A full/unsupported datagram path must never terminate the
                    // connection driver: drop the datagram and keep running.
                    tracing::warn!(role = ?self.role, ?e, "send_datagram failed; dropping datagram");
                }
            }
            TransportCmd::Close { code } => {
                tracing::trace!(role = ?self.role, code, "tcmd: Close");
                let varint = quinn::VarInt::from_u64(code)
                    .unwrap_or_else(|_| quinn::VarInt::from_u32(0));
                self.quic.close(varint, &[]);
                let _ = self.closed_tx.send(Some(code));
            }
        }
        Ok(())
    }

    fn dispatch_app_event(&mut self, ev: AppEvent) {
        match ev {
            AppEvent::ChanOpened { id } => {
                tracing::trace!(role = ?self.role, ?id, "ev: ChanOpened");
                let is_handshake = self.proto.handshake_chan() == Some(id);
                if is_handshake {
                    // Server stashes sinks until HandshakeRequested fires. The
                    // client opened the handshake chan itself and already set
                    // up its sinks in DriverCommand::OpenChan.
                    if self.role == Role::Server
                        && let std::collections::hash_map::Entry::Vacant(e) =
                            self.chans.entry(id)
                    {
                        let (sinks, rx) = chan_channels();
                        e.insert(sinks);
                        self.pending_rx.insert(id, rx);
                    }
                } else if let std::collections::hash_map::Entry::Vacant(e) = self.chans.entry(id) {
                    let (sinks, rx) = chan_channels();
                    e.insert(sinks);
                    let _ = self.accept_chan_tx.send((id, rx));
                }
            }
            AppEvent::ChanClosed { id, code } => {
                tracing::trace!(role = ?self.role, ?id, code, "ev: ChanClosed");
                self.chans.remove(&id);
                self.pending_rx.remove(&id);
                tracing::debug!(?id, code, "chan closed");
            }
            AppEvent::HandshakeRequested { id, headers } => {
                tracing::trace!(role = ?self.role, ?id, headers_n = headers.len(), "ev: HandshakeRequested");
                if let Some(tx) = self.server_handshake_tx.take()
                    && let Some(rx) = self.pending_rx.remove(&id)
                {
                    let _ = tx.send((id, headers, rx));
                }
            }
            AppEvent::HandshakeCompleted {
                id,
                accepted,
                headers: _,
            } => {
                tracing::trace!(role = ?self.role, ?id, accepted, "ev: HandshakeCompleted");
                if self.role == Role::Client
                    && let Some(p) = self.pending_handshake_open.take()
                {
                    if accepted {
                        if let Some(rx) = self.pending_rx.remove(&id) {
                            let _ = p.response.send(Ok(OpenChanOk { chan_id: id, rx }));
                        } else {
                            let _ = p.response.send(Err(Error::DriverGone));
                        }
                    } else {
                        let _ = p.response.send(Err(Error::HandshakeRejected));
                    }
                }
            }
            AppEvent::MsgReceived { id, data } => {
                tracing::trace!(role = ?self.role, ?id, len = data.len(), "ev: MsgReceived");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.msg_tx.send(data);
                }
            }
            AppEvent::XferStarted { id, mode } => {
                tracing::trace!(role = ?self.role, ?id, ?mode, "ev: XferStarted");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.xfer_tx.send(XferEvent::Started { mode });
                }
            }
            AppEvent::XferData { id, seq, data } => {
                tracing::trace!(role = ?self.role, ?id, ?seq, len = data.len(), "ev: XferData");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.xfer_tx.send(XferEvent::Data { seq, data });
                }
            }
            AppEvent::XferEnded { id } => {
                tracing::trace!(role = ?self.role, ?id, "ev: XferEnded");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.xfer_tx.send(XferEvent::Ended);
                }
            }
            AppEvent::XferRecvEnded { id } => {
                tracing::trace!(role = ?self.role, ?id, "ev: XferRecvEnded");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.xfer_tx.send(XferEvent::RecvEnded);
                }
            }
            AppEvent::XferEndAcked { id } => {
                tracing::trace!(role = ?self.role, ?id, "ev: XferEndAcked");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.xfer_tx.send(XferEvent::EndAcked);
                }
            }
            AppEvent::XferCreditsGranted { id, credits } => {
                tracing::trace!(role = ?self.role, ?id, credits, "ev: XferCreditsGranted");
                if let Some(sinks) = self.chans.get(&id) {
                    let _ = sinks.xfer_tx.send(XferEvent::CreditsGranted(credits));
                }
            }
            AppEvent::ConnectionClosed { code } => {
                tracing::trace!(role = ?self.role, code, "ev: ConnectionClosed");
                let _ = self.closed_tx.send(Some(code));
            }
        }
    }
}

fn spawn_write_pump(
    id: StreamId,
    mut send: quinn::SendStream,
    mut rx: mpsc::UnboundedReceiver<StreamWriteMsg>,
) {
    tokio::spawn(async move {
        while let Some(msg) = rx.recv().await {
            if let Some(code) = msg.code {
                let varint = quinn::VarInt::from_u64(code)
                    .unwrap_or_else(|_| quinn::VarInt::from_u32(0));
                let _ = send.reset(varint);
                return;
            }
            if let Some(data) = msg.data {
                // Stall-free write: bound it so a peer that stops reading cannot
                // pin this stream (or anything else) forever.
                match tokio::time::timeout(STREAM_WRITE_TIMEOUT, send.write_all(&data)).await {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        tracing::warn!(?id, ?e, "stream write error; resetting stream");
                        let _ = send.reset(quinn::VarInt::from_u32(0));
                        return;
                    }
                    Err(_elapsed) => {
                        tracing::warn!(?id, "stream write timed out; resetting stalled stream");
                        let _ = send.reset(quinn::VarInt::from_u32(0));
                        return;
                    }
                }
            }
            if msg.fin {
                let _ = send.finish();
                return;
            }
        }
        // Writer channel dropped without an explicit fin: half-close the stream.
        let _ = send.finish();
    });
}

fn spawn_read_pump(
    id: StreamId,
    mut recv: quinn::RecvStream,
    sink: mpsc::UnboundedSender<StreamRead>,
) {
    tokio::spawn(async move {
        let mut buf = vec![0u8; STREAM_READ_CHUNK];
        loop {
            match recv.read(&mut buf).await {
                Ok(Some(n)) => {
                    let bytes = Bytes::copy_from_slice(&buf[..n]);
                    if sink
                        .send(StreamRead {
                            stream_id: id,
                            data: Some(bytes),
                            code: None,
                        })
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(None) => {
                    let _ = sink.send(StreamRead {
                        stream_id: id,
                        data: None,
                        code: None,
                    });
                    break;
                }
                Err(err) => {
                    let code = match &err {
                        quinn::ReadError::Reset(c) => Some(c.into_inner()),
                        _ => None,
                    };
                    let _ = sink.send(StreamRead {
                        stream_id: id,
                        data: None,
                        code,
                    });
                    break;
                }
            }
        }
    });
}

async fn tick_or_pending(opt: Option<&mut tokio::time::Interval>) {
    match opt {
        Some(i) => {
            i.tick().await;
        }
        None => std::future::pending::<()>().await,
    }
}

fn translate_quic_error(err: quinn::ConnectionError) -> Error {
    match err {
        quinn::ConnectionError::ApplicationClosed(close) => {
            Error::ConnectionClosed(close.error_code.into_inner())
        }
        quinn::ConnectionError::LocallyClosed => Error::ConnectionClosed(0),
        other => Error::Quic(other),
    }
}

fn clone_terminal_error(err: &Error) -> Error {
    match err {
        Error::ConnectionClosed(c) => Error::ConnectionClosed(*c),
        Error::HandshakeRejected => Error::HandshakeRejected,
        Error::DriverGone => Error::DriverGone,
        _ => Error::DriverGone,
    }
}

pub(crate) fn build_chan(handle: Arc<DriverHandle>, chan_id: ChanId, rx: ChanRxHalves) -> Chan {
    let inner = Arc::new(ChanInner {
        id: chan_id,
        handle,
        msg_rx: Mutex::new(rx.msg_rx),
        xfer_rx: Mutex::new(rx.xfer_rx),
        xfer_active_send: std::sync::atomic::AtomicBool::new(false),
        xfer_active_recv: std::sync::atomic::AtomicBool::new(false),
    });
    Chan { inner }
}
