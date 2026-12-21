// SPDX-License-Identifier: BUSL-1.1

//! Records a task sent to cores and closes from their answers itself.
//!
//! [`super::spawn_owned_wait`] closes one request's records from its final
//! response. A task that fans one record out to several cores and decides the
//! close from all their answers owns the records instead. Once they are sent,
//! a drop of that task (an abort, or a runtime shutdown) leaves their outcome
//! unknown. [`SentRecords`] then holds the window: restart replay reaches the
//! records, and the floor files no leak.

use super::records::MintedRecords;

/// Records sent to at least one core, closed by the task that holds them.
#[must_use = "sent records hold the outcome floor until they settle or hold"]
pub(crate) struct SentRecords {
    /// `None` once a close took the records.
    records: Option<MintedRecords>,
}

impl SentRecords {
    /// Mark `records` sent. Call it in the same synchronous step as the
    /// enqueue of the requests that carry them.
    pub(crate) fn sent(records: MintedRecords) -> Self {
        records.mark_sent();
        Self {
            records: Some(records),
        }
    }

    /// Every core's outcome is final.
    pub(crate) fn settle(mut self) {
        if let Some(records) = self.records.take() {
            records.settle();
        }
    }

    /// Some core has no final outcome in this process.
    pub(crate) fn hold(mut self) {
        if let Some(records) = self.records.take() {
            records.hold();
        }
    }
}

impl Drop for SentRecords {
    fn drop(&mut self) {
        if let Some(records) = self.records.take() {
            records.hold();
        }
    }
}

#[cfg(test)]
#[path = "sent_tests.rs"]
mod tests;
