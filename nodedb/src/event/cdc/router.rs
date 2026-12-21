// SPDX-License-Identifier: BUSL-1.1

//! CDC event router: matches WriteEvents to registered change streams.
//!
//! For each WriteEvent, finds all matching change streams (by tenant,
//! collection, and operation filter), formats the event as a CdcEvent,
//! and pushes it into the stream's retention buffer.
//!
//! Every replica of a data group applies each committed entry and routes its
//! events. The router positions an event by the entry's Raft log index, not
//! by the local WAL LSN, so every replica buffers the event at the same
//! position and a consumer cursor is valid on every node.

use std::collections::HashMap;
use std::sync::Arc;

use sonic_rs;
use tracing::trace;

use super::buffer::StreamBuffer;
use super::event::CdcEvent;
use super::lag_warner::{CdcLagWarner, DEFAULT_THRESHOLD};
use super::offset::CdcOffset;
use super::position::{
    AvailabilityFloors, ChangePositionLedger, IndexSource, PartitionTail, PositionSequencer,
};
use super::registry::StreamRegistry;
use super::stream_def::{ChangeStreamDef, LateDataPolicy};
use crate::control::metrics::system::SystemMetrics;
use crate::event::types::WriteEvent;
use crate::event::watermark_tracker::WatermarkTracker;
use crate::types::DatabaseId;

const NANOS_PER_MS: u64 = 1_000_000;

/// A buffer's identity: `(database_id, tenant_id, stream_name)`.
pub type BufferKey = (DatabaseId, u64, String);

/// Manages per-stream buffers and routes events to matching streams.
pub struct CdcRouter {
    /// Stream registry (shared with DDL handlers).
    registry: Arc<StreamRegistry>,
    /// Per-stream retention buffers, keyed by `(database_id, tenant_id, stream_name)`.
    buffers: std::sync::RwLock<HashMap<BufferKey, Arc<StreamBuffer>>>,
    /// Buffers removed since the CDC ledger last persisted: their persisted
    /// events are deleted by the next flush.
    removed: std::sync::Mutex<Vec<BufferKey>>,
    /// Per-stream drop rate tracker — emits `warn!` when threshold is crossed.
    lag_warner: CdcLagWarner,
    /// System metrics for per-stream Prometheus counters. `None` in unit tests
    /// that construct a router without a full metrics registry.
    metrics: Option<Arc<SystemMetrics>>,
    /// Replicated log position of each locally applied WAL record.
    positions: ChangePositionLedger,
    /// Per-partition position allocation.
    sequencer: PositionSequencer,
    /// Per-partition first position this node serves.
    availability: AvailabilityFloors,
}

impl CdcRouter {
    pub fn new(registry: Arc<StreamRegistry>) -> Self {
        Self {
            registry,
            buffers: std::sync::RwLock::new(HashMap::new()),
            removed: std::sync::Mutex::new(Vec::new()),
            lag_warner: CdcLagWarner::new(DEFAULT_THRESHOLD),
            metrics: None,
            positions: ChangePositionLedger::default(),
            sequencer: PositionSequencer::new(),
            availability: AvailabilityFloors::new(),
        }
    }

    /// Attach system metrics so the router can update
    /// `nodedb_cdc_events_dropped_total{tenant, stream}` on each eviction.
    pub fn with_metrics(mut self, metrics: Arc<SystemMetrics>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// The replicated log positions of locally applied WAL records. The write
    /// funnel records into it, and boot recovers it from the WAL.
    pub fn positions(&self) -> &ChangePositionLedger {
        &self.positions
    }

    /// The first position this node serves per partition. A snapshot install
    /// raises it, and the CDC ledger persists it.
    pub fn availability(&self) -> &AvailabilityFloors {
        &self.availability
    }

    /// Route a WriteEvent to all matching change streams.
    ///
    /// Called from the Event Plane consumer for every event (after trigger dispatch).
    /// `watermark_tracker` is used to enforce late-data policies.
    pub fn route_event(&self, event: &WriteEvent, watermark_tracker: &WatermarkTracker) {
        // Heartbeats advance Event Plane watermarks only; a synthetic heartbeat
        // has no database owner and must never enter a database-scoped stream.
        if !event.op.is_data_event() {
            return;
        }
        // A stream names its collection by the bare catalog name, and a
        // subscriber reads that name on every event, so both use it.
        let Some(collection) =
            event.routed_collection(crate::event::unrouted::UnroutedConsumer::CdcRouter)
        else {
            return;
        };
        let op_str = event.op.to_string();
        let matching: Vec<Arc<ChangeStreamDef>> = self
            .registry
            .find_matching(event.database_id, event.tenant_id.as_u64(), collection)
            .into_iter()
            .filter(|def| def.op_filter.matches(&op_str))
            .collect();
        if matching.is_empty() {
            return;
        }

        let record_lsn = event
            .record
            .map_or(event.lsn.as_u64(), |record| record.lsn.as_u64());
        // The write's commit HLC dates the event, so every replica gives it
        // the same time. A live write carries it from its request. An event
        // rebuilt from a WAL record takes the record's.
        let Some(commit_hlc) = event
            .commit_hlc
            .or_else(|| self.positions.commit_hlc(record_lsn))
        else {
            tracing::error!(
                collection = %event.collection,
                record_lsn,
                op = %event.op,
                "CDC: a write event carries no commit HLC, and no WAL record dates it; \
                 its write path must stamp one. The event is not routed"
            );
            return;
        };
        let event_time = commit_hlc / NANOS_PER_MS;
        let (partition, source) = self.index_source(event.vshard_id.as_u32(), record_lsn);
        let position = self.sequencer.next(partition, source, record_lsn, || {
            self.buffered_tail(partition)
        });

        // Deserialize row data once (shared across all matching streams).
        let new_value = event
            .new_value
            .as_ref()
            .and_then(|v| deserialize_to_json(v));
        let old_value = event
            .old_value
            .as_ref()
            .and_then(|v| deserialize_to_json(v));

        // Compute the UPDATE field diffs once per WriteEvent (shared across fan-out).
        let field_diffs = if op_str == "UPDATE" {
            match (&old_value, &new_value) {
                (Some(old), Some(new)) => {
                    let diffs = crate::event::field_diff::compute_field_diffs(old, new);
                    if diffs.is_empty() { None } else { Some(diffs) }
                }
                _ => None,
            }
        } else {
            None
        };

        // Build the CdcEvent once and share the same Arc across every matching
        // stream. Fan-out to N streams becomes N refcount bumps, not N deep
        // copies of the payload + diffs.
        let cdc_event = Arc::new(CdcEvent {
            sequence: position.sequence,
            partition,
            collection: collection.to_string(),
            op: op_str.clone(),
            row_id: event.row_id.as_str().to_string(),
            event_time,
            lsn: record_lsn,
            index: position.index,
            epoch: position.epoch,
            tenant_id: event.tenant_id.as_u64(),
            database_id: event.database_id,
            new_value,
            old_value,
            new_value_mp: Default::default(),
            old_value_mp: Default::default(),
            schema_version: 0,
            field_diffs,
            system_time_ms: event.system_time_ms,
            valid_time_ms: event.valid_time_ms,
            source: event.source,
        });

        // RECOMPUTE correction (only built if any stream actually needs it).
        let mut recompute: Option<Arc<CdcEvent>> = None;

        for def in &matching {
            // Events of one write share its LSN, so only a strictly lower LSN
            // is late.
            let partition_wm = watermark_tracker.partition_watermark(partition);
            let is_late = event.lsn.as_u64() < partition_wm;

            if is_late {
                match def.late_data {
                    LateDataPolicy::Drop => {
                        trace!(
                            stream = %def.name,
                            lsn = event.lsn.as_u64(),
                            watermark = partition_wm,
                            "late event dropped by LATE_DATA = DROP policy"
                        );
                        continue;
                    }
                    LateDataPolicy::Allow => {}
                    LateDataPolicy::Recompute => {}
                }
            }

            let buffer = self.get_or_create_buffer(
                def.database_id,
                def.tenant_id,
                &def.name,
                &def.retention,
            );
            self.push_counted(def, &buffer, Arc::clone(&cdc_event));

            if is_late && def.late_data == LateDataPolicy::Recompute {
                let correction = recompute
                    .get_or_insert_with(|| {
                        Arc::new(CdcEvent {
                            sequence: position.correction().sequence,
                            op: "RECOMPUTE".to_string(),
                            old_value: None,
                            field_diffs: None,
                            ..(*cdc_event).clone()
                        })
                    })
                    .clone();
                self.push_counted(def, &buffer, correction);
                trace!(
                    stream = %def.name,
                    lsn = event.lsn.as_u64(),
                    "RECOMPUTE correction emitted for late event"
                );
            }

            trace!(
                stream = %def.name,
                collection = %event.collection,
                op = %op_str,
                offset = %position,
                "CDC event routed"
            );
        }
    }

    /// The partition and position source of a write of `vshard` at local
    /// record `record_lsn`: the replicated position the record applies, when
    /// the ledger knows it. The partition is the vShard. The trigger action
    /// lane positions its events by it too.
    pub(crate) fn index_source(&self, vshard: u32, record_lsn: u64) -> (u32, IndexSource) {
        match self.positions.get(record_lsn) {
            Some(position) => (
                vshard,
                IndexSource::Replicated {
                    epoch: position.epoch,
                    index: position.log_index,
                },
            ),
            None if self.positions.is_replicated() => (vshard, IndexSource::Unmapped),
            None => (vshard, IndexSource::Local(record_lsn)),
        }
    }

    /// The highest-positioned event any change-stream buffer holds for
    /// `partition`.
    fn buffered_tail(&self, partition: u32) -> Option<PartitionTail> {
        self.stream_buffers()
            .iter()
            .filter_map(|(_, buffer)| buffer.partition_tail_event(partition))
            .max_by_key(|event| event.position())
            .map(|event| PartitionTail {
                position: event.position(),
                record_lsn: event.lsn,
            })
    }

    /// Push one event, and count and report what the push evicted.
    fn push_counted(&self, def: &ChangeStreamDef, buffer: &StreamBuffer, event: Arc<CdcEvent>) {
        let evictions = buffer.push(event);
        if evictions == 0 {
            return;
        }
        let oldest_index = buffer.earliest_offset().map_or(0, |offset| offset.index);
        self.lag_warner
            .record_drops(def.tenant_id, &def.name, evictions, oldest_index);
        if let Some(m) = &self.metrics {
            m.record_cdc_stream_drop(def.tenant_id, &def.name, evictions);
        }
    }

    /// Get or create a buffer for a stream.
    fn get_or_create_buffer(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        stream_name: &str,
        retention: &super::stream_def::RetentionConfig,
    ) -> Arc<StreamBuffer> {
        let key = (database_id, tenant_id, stream_name.to_string());

        // Fast path: read lock.
        {
            let buffers = self.buffers.read().unwrap_or_else(|p| p.into_inner());
            if let Some(buf) = buffers.get(&key) {
                return Arc::clone(buf);
            }
        }

        // Slow path: write lock + create.
        let mut buffers = self.buffers.write().unwrap_or_else(|p| p.into_inner());
        buffers
            .entry(key)
            .or_insert_with(|| {
                Arc::new(StreamBuffer::new(
                    stream_name.to_string(),
                    retention.clone(),
                ))
            })
            .clone()
    }

    /// Ensure a buffer exists for a given key (stream or topic). Creates if missing.
    pub fn ensure_buffer(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        name: &str,
        retention: &super::stream_def::RetentionConfig,
    ) -> Arc<StreamBuffer> {
        self.get_or_create_buffer(database_id, tenant_id, name, retention)
    }

    /// Get a buffer for a stream (if it exists). Used by consumers to poll events.
    pub fn get_buffer(
        &self,
        database_id: DatabaseId,
        tenant_id: u64,
        stream_name: &str,
    ) -> Option<Arc<StreamBuffer>> {
        let key = (database_id, tenant_id, stream_name.to_string());
        let buffers = self.buffers.read().unwrap_or_else(|p| p.into_inner());
        buffers.get(&key).cloned()
    }

    /// Remove a buffer when a stream is dropped.
    pub fn remove_buffer(&self, database_id: DatabaseId, tenant_id: u64, stream_name: &str) {
        let key = (database_id, tenant_id, stream_name.to_string());
        let mut buffers = self.buffers.write().unwrap_or_else(|p| p.into_inner());
        if buffers.remove(&key).is_some() {
            self.removed
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push(key);
        }
        self.lag_warner.remove_stream(tenant_id, stream_name);
    }

    /// The change streams this router routes to.
    pub fn registry(&self) -> &StreamRegistry {
        &self.registry
    }

    /// The buffer of every registered change stream. Topic buffers are left
    /// out: a durable topic hydrates its own buffer.
    pub fn stream_buffers(&self) -> Vec<(BufferKey, Arc<StreamBuffer>)> {
        let buffers = self.buffers.read().unwrap_or_else(|p| p.into_inner());
        buffers
            .iter()
            .filter(|((database_id, tenant_id, name), _)| {
                self.registry.get(*database_id, *tenant_id, name).is_some()
            })
            .map(|(key, buffer)| (key.clone(), Arc::clone(buffer)))
            .collect()
    }

    /// Take the keys of the buffers removed since the last call.
    pub fn take_removed(&self) -> Vec<BufferKey> {
        std::mem::take(&mut *self.removed.lock().unwrap_or_else(|p| p.into_inner()))
    }

    /// Return removed buffer keys a flush took but did not persist.
    pub fn requeue_removed(&self, keys: Vec<BufferKey>) {
        self.removed
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .extend(keys);
    }

    /// Snapshot of all buffer stats (for SHOW CHANGE STREAMS).
    pub fn buffer_stats(&self) -> Vec<BufferStats> {
        let buffers = self.buffers.read().unwrap_or_else(|p| p.into_inner());
        buffers
            .iter()
            .map(|((database_id, tid, name), buf)| BufferStats {
                database_id: *database_id,
                tenant_id: *tid,
                stream_name: name.clone(),
                buffered_events: buf.len(),
                total_pushed: buf.total_pushed(),
                total_evicted: buf.total_evicted(),
                earliest_offset: buf.earliest_offset(),
                latest_offset: buf.latest_offset(),
            })
            .collect()
    }
}

/// Buffer statistics for observability.
pub struct BufferStats {
    pub database_id: DatabaseId,
    pub tenant_id: u64,
    pub stream_name: String,
    pub buffered_events: usize,
    pub total_pushed: u64,
    pub total_evicted: u64,
    pub earliest_offset: Option<CdcOffset>,
    pub latest_offset: Option<CdcOffset>,
}

/// Deserialize bytes (MessagePack or JSON) to serde_json::Value.
/// A native body reads as the plain body of the same values.
fn deserialize_to_json(bytes: &[u8]) -> Option<serde_json::Value> {
    crate::data::executor::response_codec::decode_body_plain_json(bytes)
        .ok()
        .or_else(|| sonic_rs::from_slice::<serde_json::Value>(bytes).ok())
}

#[cfg(test)]
#[path = "router_tests.rs"]
mod tests;
