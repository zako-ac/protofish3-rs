use crate::config::ProtofishConfig;
use crate::error::Result;
use crate::types::{SequenceNumber, XferMode};
use crate::xfer::retrans_buffer::RetransBuffer;

pub struct XferSender {
    pub mode: XferMode,
    next_seq: SequenceNumber,
    credits: u32,
    retrans: RetransBuffer,
    final_seq: Option<SequenceNumber>,
    end_acked: bool,
}

impl XferSender {
    pub fn new(mode: XferMode, config: &ProtofishConfig) -> Self {
        Self {
            mode,
            next_seq: SequenceNumber::FIRST,
            credits: config.initial_backpressure_credits,
            retrans: RetransBuffer::new(config.max_retransmission_buffer_size),
            final_seq: None,
            end_acked: false,
        }
    }

    pub fn credits(&self) -> u32 {
        self.credits
    }

    pub fn has_credits(&self) -> bool {
        self.credits > 0
    }

    pub fn grant_credits(&mut self, additional: u32) {
        self.credits = self.credits.saturating_add(additional);
    }

    pub fn final_seq(&self) -> Option<SequenceNumber> {
        self.final_seq
    }

    pub fn last_assigned_seq(&self) -> Option<SequenceNumber> {
        if self.next_seq.0 == SequenceNumber::FIRST.0 {
            None
        } else {
            Some(SequenceNumber(self.next_seq.0 - 1))
        }
    }

    pub fn end_acked(&self) -> bool {
        self.end_acked
    }

    pub fn mark_end_acked(&mut self) {
        self.end_acked = true;
    }

    /// Assigns a sequence number to a chunk, consumes a credit, and records into
    /// the retransmission buffer when the mode supports it. Caller is responsible
    /// for actually emitting the wire frame/datagram.
    pub fn produce_chunk(&mut self, data: Vec<u8>) -> Result<(SequenceNumber, Vec<u8>)> {
        debug_assert!(self.credits > 0, "produce_chunk called with no credits");
        let seq = self.next_seq;
        self.next_seq = self.next_seq.next();
        self.credits -= 1;
        if self.mode.supports_retrans() {
            self.retrans.insert(seq, data.clone())?;
        }
        Ok((seq, data))
    }

    pub fn finalize(&mut self) -> SequenceNumber {
        let final_seq = self.last_assigned_seq().unwrap_or(SequenceNumber(0));
        self.final_seq = Some(final_seq);
        final_seq
    }

    pub fn on_ack(&mut self, latest_contiguous: SequenceNumber) {
        self.retrans.drain_up_to(latest_contiguous);
    }

    pub fn lookup_retrans(
        &self,
        seqs: &[SequenceNumber],
    ) -> Vec<(SequenceNumber, Vec<u8>)> {
        self.retrans.collect(seqs)
    }

    pub fn retrans_len(&self) -> usize {
        self.retrans.len()
    }
}
