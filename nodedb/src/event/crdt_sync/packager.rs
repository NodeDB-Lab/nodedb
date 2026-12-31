// SPDX-License-Identifier: BUSL-1.1

//! CRDT delta packager: converts WriteEvents into outbound deltas for Lite sync.
//!
//! The Event Plane consumer calls `package_and_enqueue()` for each
//! WriteEvent with `source: User`. If a connected Lite session holds an
//! authorized shape on the event's collection, the write is packaged as an
//! `OutboundDelta` and enqueued for delivery. Each session's push-time
//! checks then decide what of it leaves the server.
//!
//! **Ordering:** Per-collection monotonic sequence ensures Lite devices
//! apply deltas in LSN order. Cross-collection ordering is best-effort.
//!
//! **Payload:** An outbound delta carries the full row post-image, not a Loro
//! delta. The session sends it as a `RowPush` frame, and the last write wins.

use std::collections::HashMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicU64, Ordering};

use tracing::trace;

use super::delivery::CrdtSyncDelivery;
use super::types::{DeltaAudience, DeltaOp, OutboundDelta};
use crate::event::sink_ledger::{CrdtLedger, SinkEventKey};
use crate::event::types::{EventSource, WriteEvent, WriteOp};

/// Per-collection sequence counter for ordering enforcement.
struct SequenceTracker {
    /// collection_name → next sequence number.
    sequences: Mutex<HashMap<String, u64>>,
}

impl SequenceTracker {
    fn new() -> Self {
        Self {
            sequences: Mutex::new(HashMap::new()),
        }
    }

    fn next(&self, collection: &str) -> u64 {
        let mut seqs = self.sequences.lock().unwrap_or_else(|p| p.into_inner());
        let seq = seqs.entry(collection.to_string()).or_insert(0);
        *seq += 1;
        *seq
    }
}

/// Origin node's peer ID for CRDT attribution.
/// Set once during startup from the cluster node_id (or 0 for single-node).
static ORIGIN_PEER_ID: AtomicU64 = AtomicU64::new(0);

/// Set the origin peer ID (called once during EventPlane startup).
pub fn set_origin_peer_id(peer_id: u64) {
    ORIGIN_PEER_ID.store(peer_id, Ordering::Relaxed);
}

/// Shared packager state (owned by the Event Plane, called from consumer loop).
pub struct DeltaPackager {
    sequences: SequenceTracker,
    /// Total deltas packaged (monotonic counter).
    pub deltas_packaged: AtomicU64,
    /// Total deltas skipped (no subscribers).
    pub deltas_skipped: AtomicU64,
}

impl DeltaPackager {
    pub fn new() -> Self {
        Self {
            sequences: SequenceTracker::new(),
            deltas_packaged: AtomicU64::new(0),
            deltas_skipped: AtomicU64::new(0),
        }
    }

    /// Package a WriteEvent as an outbound delta and enqueue for delivery.
    ///
    /// Packages events from `EventSource::User`, `ImplicitClient`, `Restore`,
    /// and `CrdtSync`. `CrdtSync` writes must fan out to other subscribed Lite
    /// sessions; each session suppresses its own echo via `record_lsn`.
    /// Trigger, RaftFollower, Deferred, and InternalSink events are skipped.
    ///
    /// With a `ledger`, the event's `key` and the collection's sequence are
    /// recorded durably before the delta is handed on: an event the ledger
    /// already holds is not packaged again, and sequences continue across a
    /// restart.
    ///
    /// Returns `true` if the delta was enqueued, `false` if skipped.
    pub fn package_and_enqueue(
        &self,
        event: &WriteEvent,
        key: Option<&SinkEventKey>,
        ledger: Option<&CrdtLedger>,
        delivery: &CrdtSyncDelivery,
    ) -> bool {
        // User writes, restored rows, and CrdtSync writes change the base
        // data Lite peers hold, so all are packaged. Origin's SyncSession
        // suppresses echoing a CrdtSync write back to its sender using
        // `record_lsn`. Trigger, RaftFollower, Deferred, and InternalSink
        // events are derived or internal.
        match event.source {
            EventSource::User
            | EventSource::ImplicitClient
            | EventSource::Restore
            | EventSource::CrdtSync => {}
            EventSource::Trigger
            | EventSource::RaftFollower
            | EventSource::Deferred
            | EventSource::InternalSink => return false,
        }

        // A write event names its collection as storage keys it: qualified
        // outside the default database. Shapes, grants and the client's
        // replica use the bare name, so the delta carries the bare name. A
        // name that is not qualified for the event's database is not routed.
        let Some(collection) =
            event.routed_collection(crate::event::unrouted::UnroutedConsumer::CrdtPackager)
        else {
            self.deltas_skipped.fetch_add(1, Ordering::Relaxed);
            return false;
        };

        // Check if any connected Lite session cares about this collection.
        if !delivery.has_subscribers(event.tenant_id.as_u64(), event.database_id, collection) {
            self.deltas_skipped.fetch_add(1, Ordering::Relaxed);
            return false;
        }

        // The pre-image travels with an update or delete so the subscriber's
        // push-time check can tell whether the row was visible to it before
        // the write: that decides whether a move-out delete goes out.
        let pre_image = || event.old_value.as_ref().map(|v| v.to_vec());
        let (op, payload, prior_payload) = match event.op {
            WriteOp::Insert => (DeltaOp::Upsert, post_image(event), None),
            WriteOp::Update => (DeltaOp::Upsert, post_image(event), pre_image()),
            WriteOp::Delete => (DeltaOp::Delete, Vec::new(), pre_image()),
            // Bulk operations: each row in the batch was already emitted
            // as individual per-row events by the ring buffer path. The
            // bulk event carries aggregate metadata, not per-row payloads.
            WriteOp::BulkInsert { count } | WriteOp::BulkDelete { count } => {
                trace!(
                    collection = %event.collection,
                    count,
                    "skipping bulk event for CRDT packaging (per-row events handle delivery)"
                );
                return false;
            }
            WriteOp::Heartbeat | WriteOp::Publish => return false,
        };

        // Two tenants or databases can hold one collection name. A ledger
        // that still holds the bare-name counter seeds the new one.
        let counter = format!(
            "{}:{}:{}",
            event.database_id.as_u64(),
            event.tenant_id.as_u64(),
            event.collection
        );
        let sequence = match ledger {
            None => self.sequences.next(&counter),
            Some(ledger) => match ledger.claim(key, &counter, &event.collection) {
                Ok(Some(sequence)) => sequence,
                // Packaged before a restart: the delta already went out.
                Ok(None) => return false,
                Err(error) => {
                    // Packaging without the ledger could hand the same event
                    // on twice, so the delta is not packaged.
                    tracing::error!(
                        %error,
                        collection = %event.collection,
                        "crdt ledger unavailable; outbound delta not packaged"
                    );
                    return false;
                }
            },
        };

        let delta = OutboundDelta {
            database_id: event.database_id,
            collection: collection.to_string(),
            document_id: event.row_id.as_str().to_string(),
            payload,
            prior_payload,
            audience: DeltaAudience::Subscribers,
            op,
            valid_interval: outbound_interval(op, event.valid_interval),
            lsn: event.lsn.as_u64(),
            record_lsn: event.record.map(|r| r.lsn.as_u64()),
            tenant_id: event.tenant_id.as_u64(),
            peer_id: ORIGIN_PEER_ID.load(Ordering::Relaxed),
            sequence,
            crdt_bytes: event.crdt_bytes.clone(),
        };

        delivery.enqueue(delta);
        self.deltas_packaged.fetch_add(1, Ordering::Relaxed);

        trace!(
            collection = %event.collection,
            doc_id = %event.row_id,
            seq = sequence,
            "packaged outbound CRDT delta for Lite delivery"
        );

        true
    }
}

/// The interval an outbound delta of `op` carries.
///
/// An upsert carries the stored interval the event names. A write with no
/// interval apart from its body is a row of an engine that versions no
/// valid time beside the body, so its version holds for all time. A delete
/// is a tombstone and carries all time.
fn outbound_interval(op: DeltaOp, stored: Option<(i64, i64)>) -> (i64, i64) {
    const ALL_TIME: (i64, i64) = (i64::MIN, i64::MAX);
    match op {
        DeltaOp::Upsert => stored.unwrap_or(ALL_TIME),
        DeltaOp::Delete => ALL_TIME,
    }
}

/// The event's post-image bytes. Empty when the event carried none.
fn post_image(event: &WriteEvent) -> Vec<u8> {
    event
        .new_value
        .as_ref()
        .map(|v| v.to_vec())
        .unwrap_or_default()
}

impl Default for DeltaPackager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "packager_tests.rs"]
mod tests;
