use std::collections::BTreeMap;

use crate::error::{Error, Result};
use crate::types::SequenceNumber;

pub struct RetransBuffer {
    capacity: usize,
    entries: BTreeMap<SequenceNumber, Vec<u8>>,
}

impl RetransBuffer {
    pub fn new(capacity: usize) -> Self {
        Self {
            capacity,
            entries: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, seq: SequenceNumber, data: Vec<u8>) -> Result<()> {
        if self.entries.len() >= self.capacity {
            return Err(Error::RetransBufferOverflow);
        }
        self.entries.insert(seq, data);
        Ok(())
    }

    pub fn drain_up_to(&mut self, latest_contiguous: SequenceNumber) {
        self.entries
            .retain(|seq, _| seq.0 > latest_contiguous.0);
    }

    pub fn get(&self, seq: SequenceNumber) -> Option<&[u8]> {
        self.entries.get(&seq).map(|v| v.as_slice())
    }

    pub fn collect(&self, seqs: &[SequenceNumber]) -> Vec<(SequenceNumber, Vec<u8>)> {
        seqs.iter()
            .filter_map(|s| self.entries.get(s).map(|d| (*s, d.clone())))
            .collect()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}
