pub mod handshake;

pub use handshake::HandshakeState;

use std::collections::HashMap;

use crate::config::ProtofishConfig;
use crate::error::{Error, Result};
use crate::event::AppEvent;
use crate::frame::{
    Ack, HandshakeReq, HandshakeRes, Msg, Nack, Retrans, RetransEntry, StreamFrame,
    XferCreditUpdate, XferData, XferEnd,
};
use crate::types::{ChanId, Role, SequenceNumber, StreamId, XferMode};
use crate::xfer::Xfer;
use crate::xfer::state::XferState;

#[derive(Default)]
pub struct ChanOutbox {
    pub stream_frames: Vec<StreamFrame>,
    pub datagrams: Vec<(SequenceNumber, Vec<u8>)>,
    pub app_events: Vec<AppEvent>,
    pub close_code: Option<u64>,
}

pub struct Chan {
    pub chan_id: ChanId,
    pub stream_id: StreamId,
    pub role: Role,
    pub handshake: HandshakeState,
    pub outbound: Option<Xfer>,
    pub inbound: Option<Xfer>,
    read_buffer: Vec<u8>,
    /// Datagrams that arrived before `XferStart` was processed. The stream
    /// frame carrying `XferStart` and the datagrams carrying chunks travel on
    /// independent quinn paths, so a datagram can race ahead of the start
    /// frame even when the sender wrote start first. Buffer them and replay
    /// in `recv_xfer_start`.
    pending_datagrams: Vec<(SequenceNumber, Vec<u8>)>,
}

impl Chan {
    pub fn new(chan_id: ChanId, stream_id: StreamId, role: Role, is_first: bool) -> Self {
        let handshake = if is_first {
            match role {
                Role::Client => HandshakeState::ClientSent {
                    headers: HashMap::new(),
                },
                Role::Server => HandshakeState::ServerAwaiting,
            }
        } else {
            HandshakeState::NotRequired
        };
        Self {
            chan_id,
            stream_id,
            role,
            handshake,
            outbound: None,
            inbound: None,
            read_buffer: Vec::new(),
            pending_datagrams: Vec::new(),
        }
    }

    pub fn handshake_complete(&self) -> bool {
        self.handshake.is_completed() && self.handshake.accepted()
    }

    pub fn send_handshake_req(&mut self, headers: HashMap<String, String>, out: &mut ChanOutbox) {
        self.handshake = HandshakeState::ClientSent {
            headers: headers.clone(),
        };
        out.stream_frames
            .push(StreamFrame::HandshakeReq(HandshakeReq { headers }));
    }

    pub fn accept_handshake(
        &mut self,
        accept: bool,
        headers: HashMap<String, String>,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        let req_headers = match &self.handshake {
            HandshakeState::ServerReceivedAwaitingApp { headers } => headers.clone(),
            other => {
                return Err(Error::ProtocolViolation(format!(
                    "accept_handshake called in state {:?}",
                    other
                )));
            }
        };
        out.stream_frames.push(StreamFrame::HandshakeRes(HandshakeRes {
            accept,
            headers: headers.clone(),
        }));
        self.handshake = HandshakeState::Completed { accepted: accept };
        if accept {
            out.app_events.push(AppEvent::HandshakeCompleted {
                id: self.chan_id,
                accepted: true,
                headers: req_headers,
            });
        } else {
            out.close_code = Some(crate::error::CLOSE_CODE_HANDSHAKE_REJECTED);
        }
        Ok(())
    }

    pub fn send_msg(&mut self, data: Vec<u8>, out: &mut ChanOutbox) -> Result<()> {
        self.require_handshake()?;
        out.stream_frames.push(StreamFrame::Msg(Msg { data }));
        Ok(())
    }

    pub fn start_xfer(
        &mut self,
        mode: XferMode,
        config: &ProtofishConfig,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        self.require_handshake()?;
        if self.outbound.is_some() {
            return Err(Error::ProtocolViolation(
                "outbound xfer already in progress".into(),
            ));
        }
        self.outbound = Some(Xfer::new_outbound(mode, config));
        out.stream_frames.push(StreamFrame::XferStart(mode));
        tracing::trace!(chan_id = ?self.chan_id, ?mode, "start_xfer: outbound created");
        Ok(())
    }

    pub fn send_xfer_data(&mut self, data: Vec<u8>, out: &mut ChanOutbox) -> Result<()> {
        self.require_handshake()?;
        let xfer = self
            .outbound
            .as_mut()
            .ok_or_else(|| Error::ProtocolViolation("no outbound xfer".into()))?;
        if !xfer.state.can_send_data() {
            return Err(Error::ProtocolViolation(format!(
                "xfer in state {:?} cannot send data",
                xfer.state
            )));
        }
        let sender = xfer.sender.as_mut().expect("outbound xfer has sender");
        if !sender.has_credits() {
            return Err(Error::ProtocolViolation(
                "no credits for outbound xfer".into(),
            ));
        }
        let (seq, data) = sender.produce_chunk(data)?;
        let mode = xfer.mode;
        let credits_left = sender.credits();
        match mode {
            XferMode::Rel => {
                out.stream_frames
                    .push(StreamFrame::XferData(XferData { seq, data }));
            }
            XferMode::Unrel | XferMode::Dual => {
                out.datagrams.push((seq, data));
            }
        }
        tracing::trace!(
            chan_id = ?self.chan_id,
            ?mode,
            ?seq,
            credits_left,
            "send_xfer_data"
        );
        Ok(())
    }

    pub fn end_xfer(&mut self, out: &mut ChanOutbox) -> Result<()> {
        self.require_handshake()?;
        let xfer = self
            .outbound
            .as_mut()
            .ok_or_else(|| Error::ProtocolViolation("no outbound xfer".into()))?;
        if xfer.state != XferState::Transfering {
            return Err(Error::ProtocolViolation(format!(
                "cannot end xfer in state {:?}",
                xfer.state
            )));
        }
        let sender = xfer.sender.as_mut().expect("outbound xfer has sender");
        let final_seq = sender.finalize();
        xfer.state = XferState::Finalizing;
        out.stream_frames
            .push(StreamFrame::XferEnd(XferEnd { final_seq }));
        tracing::trace!(chan_id = ?self.chan_id, ?final_seq, "end_xfer: state=Finalizing");
        Ok(())
    }

    pub fn recv_end_xfer(&mut self, out: &mut ChanOutbox) -> Result<()> {
        self.require_handshake()?;
        let xfer = self
            .inbound
            .as_mut()
            .ok_or_else(|| Error::ProtocolViolation("no inbound xfer".into()))?;
        if xfer.state != XferState::Transfering {
            return Err(Error::ProtocolViolation(format!(
                "cannot recv-end xfer in state {:?}",
                xfer.state
            )));
        }
        let receiver = xfer.receiver.as_mut().expect("inbound xfer has receiver");
        receiver.mark_recv_end_sent();
        xfer.state = XferState::Done;
        out.stream_frames.push(StreamFrame::XferRecvEnd);
        out.app_events.push(AppEvent::XferRecvEnded { id: self.chan_id });
        self.inbound = None;
        Ok(())
    }

    pub fn grant_credits(&mut self, credits: u32, out: &mut ChanOutbox) -> Result<()> {
        self.require_handshake()?;
        let xfer = self
            .inbound
            .as_mut()
            .ok_or_else(|| Error::ProtocolViolation("no inbound xfer to grant credits".into()))?;
        let receiver = xfer.receiver.as_mut().expect("inbound xfer has receiver");
        receiver.grant_app_credits(credits);
        let to_send = receiver.drain_credit_announcement();
        if to_send > 0 {
            out.stream_frames
                .push(StreamFrame::XferCreditUpdate(XferCreditUpdate {
                    credits: to_send,
                }));
        }
        Ok(())
    }

    pub fn flush_credits(&mut self, out: &mut ChanOutbox) {
        let Some(xfer) = self.inbound.as_mut() else {
            return;
        };
        let receiver = xfer.receiver.as_mut().expect("inbound xfer has receiver");
        let to_send = receiver.force_flush_credits();
        if to_send > 0 {
            out.stream_frames
                .push(StreamFrame::XferCreditUpdate(XferCreditUpdate {
                    credits: to_send,
                }));
        }
    }

    pub fn handle_stream_bytes(
        &mut self,
        bytes: &[u8],
        config: &ProtofishConfig,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        self.read_buffer.extend_from_slice(bytes);
        loop {
            let parsed = crate::codec::parse::parse_stream_frame(&self.read_buffer);
            match parsed {
                Ok((rest, frame)) => {
                    let consumed = self.read_buffer.len() - rest.len();
                    self.read_buffer.drain(..consumed);
                    self.handle_stream_frame(frame, config, out)?;
                }
                Err(nom::Err::Incomplete(_)) => return Ok(()),
                Err(nom::Err::Error(_)) => {
                    // bounded buffer: not enough bytes yet; nom 7 returns Error on take()
                    // shortfall. Wait for more data.
                    return Ok(());
                }
                Err(nom::Err::Failure(e)) => {
                    return Err(Error::Codec(format!("stream parse failure: {:?}", e)));
                }
            }
        }
    }

    pub fn handle_datagram(
        &mut self,
        seq: SequenceNumber,
        data: Vec<u8>,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        let Some(xfer) = self.inbound.as_mut() else {
            // XferStart hasn't been processed yet — buffer for replay.
            tracing::trace!(
                chan_id = ?self.chan_id,
                ?seq,
                "handle_datagram: buffering pre-XferStart datagram"
            );
            self.pending_datagrams.push((seq, data));
            return Ok(());
        };
        if !xfer.mode.uses_datagram() {
            tracing::trace!(
                chan_id = ?self.chan_id,
                ?seq,
                mode = ?xfer.mode,
                "handle_datagram: dropping (mode does not use datagrams)"
            );
            return Ok(());
        }
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        let was_new = receiver.observe_seq(seq);
        if was_new {
            out.app_events.push(AppEvent::XferData {
                id: self.chan_id,
                seq,
                data,
            });
        }
        tracing::trace!(
            chan_id = ?self.chan_id,
            ?seq,
            was_new,
            cp = ?receiver.contiguous_prefix(),
            "handle_datagram: observed"
        );
        self.maybe_flush_nack(out);
        self.maybe_finish_fpv(out);
        Ok(())
    }

    fn handle_stream_frame(
        &mut self,
        frame: StreamFrame,
        config: &ProtofishConfig,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        if !self.handshake_complete() && !is_pre_handshake_allowed(&frame) {
            return Err(Error::HandshakeNotComplete(self.chan_id));
        }

        match frame {
            StreamFrame::HandshakeReq(req) => self.recv_handshake_req(req.headers, out),
            StreamFrame::HandshakeRes(res) => self.recv_handshake_res(res.accept, res.headers, out),
            StreamFrame::Msg(m) => {
                out.app_events.push(AppEvent::MsgReceived {
                    id: self.chan_id,
                    data: m.data,
                });
                Ok(())
            }
            StreamFrame::XferStart(mode) => self.recv_xfer_start(mode, config, out),
            StreamFrame::XferData(d) => self.recv_xfer_data(d, out),
            StreamFrame::XferEnd(e) => self.recv_xfer_end(e.final_seq, out),
            StreamFrame::XferEndAck => self.recv_xfer_end_ack(out),
            StreamFrame::XferRecvEnd => self.recv_xfer_recv_end(out),
            StreamFrame::XferCreditUpdate(u) => self.recv_credit_update(u.credits, out),
            StreamFrame::XferCreditRequest => self.recv_credit_request(out),
            StreamFrame::Ack(a) => self.recv_ack(a.latest_contiguous_seq),
            StreamFrame::Nack(n) => self.recv_nack(n.missing_seqs, out),
            StreamFrame::Retrans(r) => self.recv_retrans(r.entries, out),
            // The bytes arriving already bumped driver.last_peer_activity; the
            // frame itself carries no payload and produces no app event.
            StreamFrame::Ping => Ok(()),
        }
    }

    fn recv_handshake_req(
        &mut self,
        headers: HashMap<String, String>,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        match &self.handshake {
            HandshakeState::ServerAwaiting => {
                self.handshake = HandshakeState::ServerReceivedAwaitingApp {
                    headers: headers.clone(),
                };
                out.app_events.push(AppEvent::HandshakeRequested {
                    id: self.chan_id,
                    headers,
                });
                Ok(())
            }
            _ => Err(Error::ProtocolViolation(
                "unexpected HandshakeReq".into(),
            )),
        }
    }

    fn recv_handshake_res(
        &mut self,
        accept: bool,
        headers: HashMap<String, String>,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        match &self.handshake {
            HandshakeState::ClientSent { .. } => {
                self.handshake = HandshakeState::Completed { accepted: accept };
                out.app_events.push(AppEvent::HandshakeCompleted {
                    id: self.chan_id,
                    accepted: accept,
                    headers,
                });
                if !accept {
                    out.close_code = Some(crate::error::CLOSE_CODE_HANDSHAKE_REJECTED);
                }
                Ok(())
            }
            _ => Err(Error::ProtocolViolation(
                "unexpected HandshakeRes".into(),
            )),
        }
    }

    fn recv_xfer_start(
        &mut self,
        mode: XferMode,
        config: &ProtofishConfig,
        out: &mut ChanOutbox,
    ) -> Result<()> {
        if self.inbound.is_some() {
            return Err(Error::ProtocolViolation(
                "duplicate inbound XferStart".into(),
            ));
        }
        self.inbound = Some(Xfer::new_inbound(mode, config));
        out.app_events.push(AppEvent::XferStarted {
            id: self.chan_id,
            mode,
        });
        // Replay datagrams that raced ahead of `XferStart`. For non-datagram
        // modes they're discarded by `handle_datagram`.
        let pending = std::mem::take(&mut self.pending_datagrams);
        tracing::trace!(
            chan_id = ?self.chan_id,
            ?mode,
            pending = pending.len(),
            "recv_xfer_start: replaying buffered datagrams"
        );
        for (seq, data) in pending {
            self.handle_datagram(seq, data, out)?;
        }
        Ok(())
    }

    fn recv_xfer_data(&mut self, d: XferData, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.inbound.as_mut() else {
            return Err(Error::ProtocolViolation("XferData with no inbound xfer".into()));
        };
        if xfer.mode != XferMode::Rel {
            return Err(Error::ProtocolViolation(
                "XferData on non-Rel xfer".into(),
            ));
        }
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        let was_new = receiver.observe_seq(d.seq);
        if was_new {
            out.app_events.push(AppEvent::XferData {
                id: self.chan_id,
                seq: d.seq,
                data: d.data,
            });
        }
        self.maybe_finish_fpv(out);
        Ok(())
    }

    fn recv_xfer_end(&mut self, final_seq: SequenceNumber, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.inbound.as_mut() else {
            return Err(Error::ProtocolViolation("XferEnd with no inbound xfer".into()));
        };
        if xfer.state != XferState::Transfering {
            return Err(Error::ProtocolViolation(format!(
                "XferEnd in state {:?}",
                xfer.state
            )));
        }
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        receiver.set_expected_final_seq(final_seq);
        let cp = receiver.contiguous_prefix();
        xfer.state = XferState::Finalizing;
        tracing::trace!(
            chan_id = ?self.chan_id,
            ?final_seq,
            ?cp,
            "recv_xfer_end: state=Finalizing"
        );
        self.maybe_flush_nack(out);
        self.maybe_finish_fpv(out);
        Ok(())
    }

    fn recv_xfer_end_ack(&mut self, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.outbound.as_mut() else {
            return Err(Error::ProtocolViolation(
                "XferEndAck with no outbound xfer".into(),
            ));
        };
        if xfer.state != XferState::Finalizing {
            return Err(Error::ProtocolViolation(format!(
                "XferEndAck in state {:?}",
                xfer.state
            )));
        }
        let sender = xfer.sender.as_mut().expect("outbound has sender");
        sender.mark_end_acked();
        xfer.state = XferState::Done;
        out.app_events.push(AppEvent::XferEndAcked { id: self.chan_id });
        self.outbound = None;
        tracing::trace!(chan_id = ?self.chan_id, "recv_xfer_end_ack: outbound complete");
        Ok(())
    }

    fn recv_xfer_recv_end(&mut self, out: &mut ChanOutbox) -> Result<()> {
        if self.outbound.is_none() {
            return Err(Error::ProtocolViolation(
                "XferRecvEnd with no outbound xfer".into(),
            ));
        }
        self.outbound = None;
        out.app_events.push(AppEvent::XferRecvEnded { id: self.chan_id });
        Ok(())
    }

    fn recv_credit_update(&mut self, credits: u32, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.outbound.as_mut() else {
            return Err(Error::ProtocolViolation(
                "XferCreditUpdate with no outbound xfer".into(),
            ));
        };
        let sender = xfer.sender.as_mut().expect("outbound has sender");
        sender.grant_credits(credits);
        tracing::trace!(
            chan_id = ?self.chan_id,
            granted = credits,
            total = sender.credits(),
            "recv_credit_update"
        );
        out.app_events.push(AppEvent::XferCreditsGranted {
            id: self.chan_id,
            credits,
        });
        Ok(())
    }

    fn recv_credit_request(&mut self, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.inbound.as_mut() else {
            return Ok(());
        };
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        let v = receiver.force_flush_credits();
        if v > 0 {
            out.stream_frames
                .push(StreamFrame::XferCreditUpdate(XferCreditUpdate {
                    credits: v,
                }));
        }
        Ok(())
    }

    fn recv_ack(&mut self, latest: SequenceNumber) -> Result<()> {
        let Some(xfer) = self.outbound.as_mut() else {
            return Ok(());
        };
        let sender = xfer.sender.as_mut().expect("outbound has sender");
        sender.on_ack(latest);
        Ok(())
    }

    fn recv_nack(&mut self, missing: Vec<SequenceNumber>, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.outbound.as_mut() else {
            return Ok(());
        };
        if !xfer.state.can_retrans() {
            return Ok(());
        }
        let sender = xfer.sender.as_ref().expect("outbound has sender");
        let entries: Vec<RetransEntry> = sender
            .lookup_retrans(&missing)
            .into_iter()
            .map(|(seq, data)| RetransEntry { seq, data })
            .collect();
        tracing::trace!(
            chan_id = ?self.chan_id,
            requested = missing.len(),
            served = entries.len(),
            "recv_nack: sending Retrans"
        );
        if !entries.is_empty() {
            out.stream_frames
                .push(StreamFrame::Retrans(Retrans { entries }));
        }
        Ok(())
    }

    fn recv_retrans(&mut self, entries: Vec<RetransEntry>, out: &mut ChanOutbox) -> Result<()> {
        let Some(xfer) = self.inbound.as_mut() else {
            return Ok(());
        };
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        let n = entries.len();
        for entry in entries {
            let was_new = receiver.observe_seq(entry.seq);
            if was_new {
                out.app_events.push(AppEvent::XferData {
                    id: self.chan_id,
                    seq: entry.seq,
                    data: entry.data,
                });
            }
        }
        tracing::trace!(
            chan_id = ?self.chan_id,
            entries = n,
            cp = ?receiver.contiguous_prefix(),
            "recv_retrans"
        );
        self.maybe_flush_nack(out);
        self.maybe_finish_fpv(out);
        Ok(())
    }

    fn maybe_flush_nack(&mut self, out: &mut ChanOutbox) {
        let Some(xfer) = self.inbound.as_mut() else {
            return;
        };
        if !xfer.mode.supports_retrans() && xfer.state != XferState::Finalizing {
            return;
        }
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        let missing = receiver.missing_seqs();
        if !missing.is_empty() {
            tracing::trace!(
                chan_id = ?self.chan_id,
                missing = ?missing,
                "maybe_flush_nack: sending Nack"
            );
            out.stream_frames
                .push(StreamFrame::Nack(Nack { missing_seqs: missing }));
        }
        if let Some(cp) = receiver.take_pending_ack() {
            tracing::trace!(
                chan_id = ?self.chan_id,
                ?cp,
                "maybe_flush_nack: sending Ack"
            );
            out.stream_frames.push(StreamFrame::Ack(Ack {
                latest_contiguous_seq: cp,
            }));
        }
    }

    // Receiver-side close contract: `AppEvent::XferEnded` is emitted only here,
    // gated on the same `fpv_complete()` check that puts `XferEndAck` on the
    // wire. "Channel close" for an inbound xfer means we acked the end — i.e.,
    // we got every packet up to `final_seq`. Do not emit `XferEnded` from
    // `recv_xfer_end` directly; that frame only sets `expected_final_seq` and
    // moves to `Finalizing`.
    fn maybe_finish_fpv(&mut self, out: &mut ChanOutbox) {
        let Some(xfer) = self.inbound.as_mut() else {
            return;
        };
        if xfer.state != XferState::Finalizing {
            return;
        }
        let receiver = xfer.receiver.as_mut().expect("inbound has receiver");
        if receiver.fpv_complete() && !receiver.end_acked() {
            receiver.mark_end_acked();
            xfer.state = XferState::Done;
            out.stream_frames.push(StreamFrame::XferEndAck);
            out.app_events.push(AppEvent::XferEnded { id: self.chan_id });
            self.inbound = None;
            tracing::trace!(chan_id = ?self.chan_id, "maybe_finish_fpv: XferEndAck + XferEnded");
        }
    }

    fn require_handshake(&self) -> Result<()> {
        if !self.handshake_complete() {
            Err(Error::HandshakeNotComplete(self.chan_id))
        } else {
            Ok(())
        }
    }
}

fn is_pre_handshake_allowed(f: &StreamFrame) -> bool {
    matches!(
        f,
        StreamFrame::HandshakeReq(_) | StreamFrame::HandshakeRes(_) | StreamFrame::Ping
    )
}

