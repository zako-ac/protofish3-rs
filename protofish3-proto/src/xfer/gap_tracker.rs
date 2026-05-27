use std::collections::BTreeSet;

use crate::types::SequenceNumber;

pub struct GapTracker {
    contiguous_prefix: SequenceNumber,
    received_above_prefix: BTreeSet<SequenceNumber>,
    highest_seen: Option<SequenceNumber>,
}

impl Default for GapTracker {
    fn default() -> Self {
        Self::new()
    }
}

impl GapTracker {
    pub fn new() -> Self {
        Self {
            contiguous_prefix: SequenceNumber(0),
            received_above_prefix: BTreeSet::new(),
            highest_seen: None,
        }
    }

    pub fn observe(&mut self, seq: SequenceNumber) -> bool {
        if seq.0 <= self.contiguous_prefix.0 {
            return false;
        }
        let inserted = self.received_above_prefix.insert(seq);

        match self.highest_seen {
            None => self.highest_seen = Some(seq),
            Some(h) if seq.0 > h.0 => self.highest_seen = Some(seq),
            _ => {}
        }

        // collapse contiguous-prefix: keep advancing while the next seq is present.
        loop {
            let next = SequenceNumber(self.contiguous_prefix.0 + 1);
            if self.received_above_prefix.remove(&next) {
                self.contiguous_prefix = next;
            } else {
                break;
            }
        }
        inserted
    }

    pub fn contiguous_prefix(&self) -> SequenceNumber {
        self.contiguous_prefix
    }

    pub fn highest_seen(&self) -> Option<SequenceNumber> {
        self.highest_seen
    }

    pub fn missing_below_highest(&self) -> Vec<SequenceNumber> {
        let Some(highest) = self.highest_seen else {
            return Vec::new();
        };
        let mut missing = Vec::new();
        let mut s = self.contiguous_prefix.0 + 1;
        while s < highest.0 {
            let candidate = SequenceNumber(s);
            if !self.received_above_prefix.contains(&candidate) {
                missing.push(candidate);
            }
            s += 1;
        }
        missing
    }

    /// Returns every seq in `(contiguous_prefix, upper]` not yet observed.
    /// Used once the final seq is known so the receiver can NACK tail seqs
    /// that fall above `highest_seen`.
    pub fn missing_up_to(&self, upper: SequenceNumber) -> Vec<SequenceNumber> {
        let mut missing = Vec::new();
        let mut s = self.contiguous_prefix.0 + 1;
        while s <= upper.0 {
            let candidate = SequenceNumber(s);
            if !self.received_above_prefix.contains(&candidate) {
                missing.push(candidate);
            }
            s += 1;
        }
        missing
    }
}
