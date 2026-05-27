use std::collections::{HashMap, VecDeque};
use std::time::Instant;

use crate::chan::{Chan, ChanOutbox};
use crate::codec;
use crate::config::ProtofishConfig;
use crate::error::{CLOSE_CODE_NORMAL, Error, Result};
use crate::event::AppEvent;
use crate::frame::{DatagramPacket, StreamFrame};
use crate::transport::{TransportCmd, TransportEvent};
use crate::types::{ChanId, Role, SequenceNumber, StreamId, XferMode};

pub struct Conn {
    role: Role,
    config: ProtofishConfig,
    chans: HashMap<ChanId, Chan>,
    stream_to_chan: HashMap<StreamId, ChanId>,
    next_chan_id: u64,
    next_stream_id: u64,
    handshake_chan: Option<ChanId>,
    pending_io: VecDeque<TransportCmd>,
    events: VecDeque<AppEvent>,
    closed: bool,
    last_ping_sent: Option<Instant>,
}

impl Conn {
    pub fn new(role: Role, config: ProtofishConfig) -> Self {
        let next_stream_id = match role {
            Role::Client => 0,
            Role::Server => 1,
        };
        Self {
            role,
            config,
            chans: HashMap::new(),
            stream_to_chan: HashMap::new(),
            next_chan_id: 1,
            next_stream_id,
            handshake_chan: None,
            pending_io: VecDeque::new(),
            events: VecDeque::new(),
            closed: false,
            last_ping_sent: None,
        }
    }

    pub fn role(&self) -> Role {
        self.role
    }

    pub fn config(&self) -> &ProtofishConfig {
        &self.config
    }

    // --- app inputs ---

    pub fn open_chan(&mut self, headers: HashMap<String, String>) -> Result<ChanId> {
        /*
        if self.role != Role::Client {
            return Err(Error::ProtocolViolation(
                "only clients can open chans".into(),
            ));
        }
        */
        let is_first = self.handshake_chan.is_none();
        let chan_id = self.allocate_chan_id();
        let stream_id = self.allocate_stream_id();
        let mut chan = Chan::new(chan_id, stream_id, self.role, is_first);
        self.pending_io
            .push_back(TransportCmd::OpenBiStream { id: stream_id });

        let mut out = ChanOutbox::default();
        if is_first {
            chan.send_handshake_req(headers, &mut out);
            self.handshake_chan = Some(chan_id);
        }
        self.flush_outbox(stream_id, chan_id, out);
        self.stream_to_chan.insert(stream_id, chan_id);
        self.chans.insert(chan_id, chan);
        Ok(chan_id)
    }

    pub fn accept_handshake(
        &mut self,
        id: ChanId,
        accept: bool,
        headers: HashMap<String, String>,
    ) -> Result<()> {
        let chan = self.chans.get_mut(&id).ok_or(Error::UnknownChan(id))?;
        let stream_id = chan.stream_id;
        let mut out = ChanOutbox::default();
        chan.accept_handshake(accept, headers, &mut out)?;
        self.flush_outbox(stream_id, id, out);
        Ok(())
    }

    pub fn send_msg(&mut self, id: ChanId, data: Vec<u8>) -> Result<()> {
        self.dispatch(id, |chan, out| chan.send_msg(data, out))
    }

    pub fn start_xfer(&mut self, id: ChanId, mode: XferMode) -> Result<()> {
        let cfg = self.config.clone();
        self.dispatch(id, |chan, out| chan.start_xfer(mode, &cfg, out))
    }

    pub fn send_xfer_data(&mut self, id: ChanId, data: Vec<u8>) -> Result<()> {
        self.dispatch(id, |chan, out| chan.send_xfer_data(data, out))
    }

    pub fn end_xfer(&mut self, id: ChanId) -> Result<()> {
        self.dispatch(id, |chan, out| chan.end_xfer(out))
    }

    pub fn recv_end_xfer(&mut self, id: ChanId) -> Result<()> {
        self.dispatch(id, |chan, out| chan.recv_end_xfer(out))
    }

    pub fn grant_credits(&mut self, id: ChanId, credits: u32) -> Result<()> {
        self.dispatch(id, |chan, out| chan.grant_credits(credits, out))
    }

    pub fn close(&mut self, code: u64) {
        if self.closed {
            return;
        }
        self.closed = true;
        tracing::trace!(role = ?self.role, code, "conn.close");
        self.pending_io.push_back(TransportCmd::Close { code });
        self.events.push_back(AppEvent::ConnectionClosed { code });
    }

    // --- transport inputs ---

    pub fn handle_transport_event(&mut self, _now: Instant, ev: TransportEvent<'_>) -> Result<()> {
        match ev {
            TransportEvent::BiStreamOpened { id } => {
                if self.stream_to_chan.contains_key(&id) {
                    return Ok(());
                }
                let is_first = self.handshake_chan.is_none() && self.role == Role::Server;
                let chan_id = self.allocate_chan_id();
                let chan = Chan::new(chan_id, id, self.role, is_first);
                if is_first {
                    self.handshake_chan = Some(chan_id);
                }
                self.stream_to_chan.insert(id, chan_id);
                self.chans.insert(chan_id, chan);
                self.events.push_back(AppEvent::ChanOpened { id: chan_id });
                tracing::trace!(
                    role = ?self.role,
                    ?chan_id,
                    stream_id = ?id,
                    is_first,
                    "BiStreamOpened: chan created"
                );
                Ok(())
            }
            TransportEvent::StreamReadable { id, data } => {
                let chan_id = match self.stream_to_chan.get(&id) {
                    Some(c) => *c,
                    None => {
                        return Err(Error::ProtocolViolation(format!(
                            "StreamReadable for unknown stream {:?}",
                            id
                        )));
                    }
                };
                let cfg = self.config.clone();
                let chan = self.chans.get_mut(&chan_id).expect("chan exists");
                let stream_id = chan.stream_id;
                let mut out = ChanOutbox::default();
                chan.handle_stream_bytes(data, &cfg, &mut out)?;
                self.flush_outbox(stream_id, chan_id, out);
                Ok(())
            }
            TransportEvent::StreamWritable { id: _ } => Ok(()),
            TransportEvent::StreamClosed { id, code } => {
                if let Some(chan_id) = self.stream_to_chan.remove(&id) {
                    tracing::trace!(
                        role = ?self.role,
                        ?chan_id,
                        stream_id = ?id,
                        code,
                        "StreamClosed: chan removed"
                    );
                    self.chans.remove(&chan_id);
                    self.events
                        .push_back(AppEvent::ChanClosed { id: chan_id, code });
                }
                Ok(())
            }
            TransportEvent::DatagramReceived { data } => {
                let pkt = codec::decode_datagram_packet(data)?;
                let chan_id = pkt.chan_id;
                let chan = match self.chans.get_mut(&chan_id) {
                    Some(c) => c,
                    None => return Ok(()),
                };
                let stream_id = chan.stream_id;
                let mut out = ChanOutbox::default();
                chan.handle_datagram(pkt.seq, pkt.data, &mut out)?;
                self.flush_outbox(stream_id, chan_id, out);
                Ok(())
            }
            TransportEvent::ConnectionClosed { code } => {
                tracing::trace!(role = ?self.role, code, "TransportEvent::ConnectionClosed");
                self.chans.clear();
                self.stream_to_chan.clear();
                self.events.push_back(AppEvent::ConnectionClosed { code });
                Ok(())
            }
        }
    }

    pub fn handle_timeout(&mut self, now: Instant) -> Result<()> {
        self.maybe_emit_ping(now);
        Ok(())
    }

    fn maybe_emit_ping(&mut self, now: Instant) {
        if self.closed {
            return;
        }
        let Some(interval) = self.config.keepalive_interval else {
            return;
        };
        let Some(chan_id) = self.handshake_chan else {
            return;
        };
        let Some(chan) = self.chans.get(&chan_id) else {
            return;
        };
        let stream_id = chan.stream_id;
        if let Some(last) = self.last_ping_sent
            && now.duration_since(last) < interval
        {
            return;
        }
        let bytes = codec::encode_stream_frame(&StreamFrame::Ping);
        self.pending_io.push_back(TransportCmd::WriteStream {
            id: stream_id,
            data: bytes,
            fin: false,
        });
        self.last_ping_sent = Some(now);
    }

    // --- outputs (caller drains) ---

    pub fn poll_transport(&mut self) -> Option<TransportCmd> {
        self.pending_io.pop_front()
    }

    pub fn poll_app_event(&mut self) -> Option<AppEvent> {
        self.events.pop_front()
    }

    pub fn poll_timeout(&mut self) -> Option<Instant> {
        None
    }

    // --- internals ---

    fn dispatch<F>(&mut self, id: ChanId, op: F) -> Result<()>
    where
        F: FnOnce(&mut Chan, &mut ChanOutbox) -> Result<()>,
    {
        let chan = self.chans.get_mut(&id).ok_or(Error::UnknownChan(id))?;
        let stream_id = chan.stream_id;
        let mut out = ChanOutbox::default();
        op(chan, &mut out)?;
        self.flush_outbox(stream_id, id, out);
        Ok(())
    }

    fn flush_outbox(&mut self, stream_id: StreamId, chan_id: ChanId, out: ChanOutbox) {
        for frame in out.stream_frames {
            let bytes = codec::encode_stream_frame(&frame);
            self.pending_io.push_back(TransportCmd::WriteStream {
                id: stream_id,
                data: bytes,
                fin: false,
            });
        }
        for (seq, data) in out.datagrams {
            let pkt = DatagramPacket { chan_id, seq, data };
            let bytes = codec::encode_datagram_packet(&pkt);
            self.pending_io
                .push_back(TransportCmd::WriteDatagram { data: bytes });
        }
        for ev in out.app_events {
            self.events.push_back(ev);
        }
        if let Some(code) = out.close_code {
            self.close(code);
        }
    }

    fn allocate_chan_id(&mut self) -> ChanId {
        let id = ChanId(self.next_chan_id);
        self.next_chan_id += 1;
        id
    }

    fn allocate_stream_id(&mut self) -> StreamId {
        let id = StreamId(self.next_stream_id);
        self.next_stream_id += 4;
        id
    }
}

impl Conn {
    pub fn close_normal(&mut self) {
        self.close(CLOSE_CODE_NORMAL);
    }

    pub fn chan(&self, id: ChanId) -> Option<&Chan> {
        self.chans.get(&id)
    }

    pub fn handshake_chan(&self) -> Option<ChanId> {
        self.handshake_chan
    }

    pub fn outbound_credits(&self, id: ChanId) -> Option<u32> {
        self.chans
            .get(&id)
            .and_then(|c| c.outbound.as_ref())
            .and_then(|x| x.sender.as_ref())
            .map(|s| s.credits())
    }

    pub fn inbound_contiguous_prefix(&self, id: ChanId) -> Option<SequenceNumber> {
        self.chans
            .get(&id)
            .and_then(|c| c.inbound.as_ref())
            .and_then(|x| x.receiver.as_ref())
            .map(|r| r.contiguous_prefix())
    }
}
