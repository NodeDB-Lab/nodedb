// SPDX-License-Identifier: BUSL-1.1

//! Inputs and outputs of a stream consume.

use std::collections::BTreeMap;
use std::sync::Arc;

use crate::event::cdc::event::CdcEvent;
use crate::event::cdc::offset::CdcOffset;

/// Parameters for consuming events from a stream.
pub struct ConsumeParams<'a> {
    pub database_id: crate::types::DatabaseId,
    pub tenant_id: u64,
    pub stream_name: &'a str,
    pub group_name: &'a str,
    /// Optional: consume from a specific partition only.
    pub partition: Option<u32>,
    /// Maximum events to return.
    pub limit: usize,
}

/// Result of consuming events from a stream.
pub struct ConsumeResult {
    /// The events read from the buffer. Events are shared `Arc<CdcEvent>`
    /// so consumer fan-out (webhook, Kafka, SHOW, commit) doesn't deep-clone.
    pub events: Vec<Arc<CdcEvent>>,
    /// Per-partition latest composite position seen in this batch.
    pub partition_offsets: Vec<(u32, CdcOffset)>,
    /// Number of events dropped from this stream's buffer since the consumer
    /// group's previous poll. Zero on the first ever poll for this group, or
    /// when no evictions have occurred.
    pub evicted_since_last_poll: u64,
    /// Oldest composite position still available in the stream buffer. The
    /// initial position means the buffer is empty.
    pub oldest_available_offset: CdcOffset,
}

/// The highest position of each partition in `events`, by partition.
pub fn batch_tails(events: &[Arc<CdcEvent>]) -> Vec<(u32, CdcOffset)> {
    let mut tails: BTreeMap<u32, CdcOffset> = BTreeMap::new();
    for event in events {
        let tail = tails.entry(event.partition).or_insert(CdcOffset::ZERO);
        if event.position() > *tail {
            *tail = event.position();
        }
    }
    tails.into_iter().collect()
}

#[cfg(test)]
#[path = "params_tests.rs"]
mod tests;
