use crate::config::ProtofishConfig;
use crate::types::{SequenceNumber, XferMode};
use crate::xfer::gap_tracker::GapTracker;

pub struct XferReceiver {
    pub mode: XferMode,
    gap: GapTracker,
    expected_final_seq: Option<SequenceNumber>,
    ungranted_credits: u32,
    credit_batch_size: u32,
    last_announced_contiguous: SequenceNumber,
    pending_ack: bool,
    end_acked: bool,
    recv_end_sent: bool,
}

impl XferReceiver {
    pub fn new(mode: XferMode, config: &ProtofishConfig) -> Self {
        Self {
            mode,
            gap: GapTracker::new(),
            expected_final_seq: None,
            ungranted_credits: 0,
            credit_batch_size: config.xfer_credit_update_batch_size.unwrap_or(1),
            last_announced_contiguous: SequenceNumber(0),
            pending_ack: false,
            end_acked: false,
            recv_end_sent: false,
        }
    }

    pub fn observe_seq(&mut self, seq: SequenceNumber) -> bool {
        let was_new = self.gap.observe(seq);
        if was_new {
            self.pending_ack = true;
        }
        was_new
    }

    pub fn contiguous_prefix(&self) -> SequenceNumber {
        self.gap.contiguous_prefix()
    }

    pub fn missing_seqs(&self) -> Vec<SequenceNumber> {
        match self.expected_final_seq {
            Some(final_seq) => self.gap.missing_up_to(final_seq),
            None => self.gap.missing_below_highest(),
        }
    }

    pub fn set_expected_final_seq(&mut self, seq: SequenceNumber) {
        self.expected_final_seq = Some(seq);
    }

    pub fn expected_final_seq(&self) -> Option<SequenceNumber> {
        self.expected_final_seq
    }

    pub fn fpv_complete(&self) -> bool {
        match self.expected_final_seq {
            Some(final_seq) => self.gap.contiguous_prefix().0 >= final_seq.0,
            None => false,
        }
    }

    pub fn grant_app_credits(&mut self, n: u32) {
        self.ungranted_credits = self.ungranted_credits.saturating_add(n);
    }

    /// Returns the number of credits the receiver should announce to the sender
    /// right now, draining the batch. Returns 0 if below threshold.
    pub fn drain_credit_announcement(&mut self) -> u32 {
        if self.ungranted_credits == 0 {
            return 0;
        }
        if self.ungranted_credits >= self.credit_batch_size {
            let to_send = self.ungranted_credits;
            self.ungranted_credits = 0;
            to_send
        } else {
            0
        }
    }

    pub fn force_flush_credits(&mut self) -> u32 {
        let v = self.ungranted_credits;
        self.ungranted_credits = 0;
        v
    }

    pub fn take_pending_ack(&mut self) -> Option<SequenceNumber> {
        if !self.pending_ack {
            return None;
        }
        let cp = self.gap.contiguous_prefix();
        if cp.0 <= self.last_announced_contiguous.0 {
            return None;
        }
        self.pending_ack = false;
        self.last_announced_contiguous = cp;
        Some(cp)
    }

    pub fn mark_end_acked(&mut self) {
        self.end_acked = true;
    }

    pub fn end_acked(&self) -> bool {
        self.end_acked
    }

    pub fn mark_recv_end_sent(&mut self) {
        self.recv_end_sent = true;
    }

    pub fn recv_end_sent(&self) -> bool {
        self.recv_end_sent
    }
}
