// SPDX-License-Identifier: BUSL-1.1

//! The bytes of the record a COPY stream's last slice left incomplete.
//!
//! The memory governor holds a reservation for every byte of the buffer.
//! The tails of all open loads therefore share one bound. A tail reserves
//! before it grows. A record the governor refuses to hold stops the load.

use nodedb_mem::{MemError, ReservationToken, ScopedMemory};

/// The smallest reservation of a tail. A tail at most this large keeps its
/// buffer between records, since most slices end inside a record.
const MIN_TAIL_RESERVATION: usize = 64 * 1024;

/// One COPY stream's incomplete record and its reservations.
pub(super) struct RecordTail {
    bytes: Vec<u8>,
    memory: ScopedMemory,
    /// One token per growth. Each growth at least doubles `reserved`, so this
    /// list stays short.
    tokens: Vec<ReservationToken>,
    /// The bytes `tokens` hold.
    reserved: usize,
}

impl RecordTail {
    pub(super) fn new(memory: ScopedMemory) -> Self {
        Self {
            bytes: Vec::new(),
            memory,
            tokens: Vec::new(),
            reserved: 0,
        }
    }

    pub(super) fn len(&self) -> usize {
        self.bytes.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Append `more`, reserving first. A refusal leaves the tail unchanged.
    pub(super) fn extend(&mut self, more: &[u8]) -> Result<(), MemError> {
        let needed = self.bytes.len().saturating_add(more.len());
        if needed > self.reserved {
            self.grow(needed)?;
        }
        self.bytes.extend_from_slice(more);
        Ok(())
    }

    /// Reserve at least double, so a record that arrives a byte at a time
    /// takes few tokens.
    fn grow(&mut self, needed: usize) -> Result<(), MemError> {
        let target = needed
            .max(self.reserved.saturating_mul(2))
            .max(MIN_TAIL_RESERVATION);
        let token = self.memory.reserve(target - self.reserved)?;
        self.reserved = target;
        self.tokens.push(token);
        self.bytes.reserve_exact(target - self.bytes.len());
        Ok(())
    }

    /// The carried bytes. The reservations stay until [`Self::reuse`] or the
    /// tail drops, since the caller still holds the buffer.
    pub(super) fn take(&mut self) -> Vec<u8> {
        std::mem::take(&mut self.bytes)
    }

    /// Hand back the buffer of [`Self::take`] once its records are loaded. A
    /// large buffer frees here and its reservations release.
    pub(super) fn reuse(&mut self, mut buffer: Vec<u8>) {
        if self.reserved > MIN_TAIL_RESERVATION {
            self.tokens.clear();
            self.reserved = 0;
            return;
        }
        buffer.clear();
        self.bytes = buffer;
    }
}

#[cfg(test)]
#[path = "tail_tests.rs"]
mod tests;
