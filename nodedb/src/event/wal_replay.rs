// SPDX-License-Identifier: BUSL-1.1

//! WAL replay: converts WAL records into WriteEvents for Event Plane recovery.
//!
//! On startup or when entering WAL Catchup Mode, the Event Plane reads WAL
//! records from a given LSN forward and reconstructs WriteEvents from the
//! MessagePack-encoded payloads.
//!
//! Each WAL record type has a known payload format (see `wal_dispatch.rs`):
//! - `Put`: `(collection, document_id, value)` for documents,
//!   `("kv_put", collection, key, value, ttl_ms, expire_at_ms, surrogate,
//!   declared)` for
//!   KV, a map-encoded `EdgePutRedo` carrying both endpoint surrogates for
//!   graph edges
//! - `Delete`: `(collection, document_id)` for documents,
//!   `("kv_delete", collection, keys)` for KV, a map-encoded `EdgeDeleteRedo`
//!   carrying both endpoint surrogates for graph edges
//! - `GraphNodeLabelSet` / `GraphNodeLabelRemove`: a `NodeLabelRedo` — surface
//!   on the nameable `__graph_node_labels__` CDC stream
//! - `VectorPut`: `(collection, vector, dim)` — not a document write event
//! - `VectorDelete`: `(collection, vector_id)` — not a document write event
//!
//! The Event Plane reconstructs events for data-mutating operations (Put,
//! Delete, KV, graph edges + node labels). A `TransactionRedo` — the durable
//! payload of a Calvin cross-shard commit — is decomposed into one WriteEvent
//! per write sub-op (each sub-op payload is in the same shape as its raw per-op
//! WAL record, so the same parsers apply), so triggers/CDC/change-streams fire
//! on restart. Vector and CRDT operations are handled by their own replay paths
//! and are not yet emitted as WriteEvents.

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;
use tracing::{error, trace, warn};

use crate::event::types::{EventSource, WriteEvent};
use crate::event::wal_replay_kind::{RowRecord, row_kind};
use crate::event::wal_replay_parse::{
    is_edge_record, parse_delete_record, parse_graph_node_label_record, parse_put_record,
};
use crate::event::wal_replay_scope::{ReplayScope, RowSources};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use crate::wal::WalManager;
use crate::wal::redo::{ChunkFetch, StreamContents};

use crate::engine::timeseries::install_outcome::TsOutcomeIndex;
use std::path::Path;

/// Replay WAL records from `from_lsn` forward and convert to WriteEvents.
///
/// Filters records to only those routed to `core_id` (by vShard % num_cores).
/// Returns events in LSN order, ready to be processed by the consumer.
///
/// `base_sequence` is the starting sequence number for the replayed events
/// (continues from the consumer's last known sequence).
///
/// `outcome_dir` is the timeseries install-outcome store of `core_id`
/// (`install_outcome`). A by-name timeseries install rebuilds exactly the
/// events its outcome names.
pub fn replay_wal_to_events(
    wal: &WalManager,
    from_lsn: Lsn,
    core_id: usize,
    num_cores: usize,
    base_sequence: u64,
    outcome_dir: &Path,
) -> crate::Result<Vec<WriteEvent>> {
    let records = wal.replay_from(from_lsn)?;
    let outcomes = TsOutcomeIndex::load(outcome_dir)?;
    convert_records_to_events(
        &records,
        from_lsn,
        core_id,
        num_cores,
        base_sequence,
        &outcomes,
        &mut |reference| wal.fetch_stream_content(reference),
    )
}

/// Replay WAL records using mmap (tier-2 catchup path).
///
/// Same conversion logic as `replay_wal_to_events` but uses `MmapWalReader`
/// for sealed segments — the kernel manages page residency without pinning
/// slab memory. This is the preferred path for WAL Catchup Mode.
pub fn replay_wal_mmap(
    wal: &WalManager,
    from_lsn: Lsn,
    core_id: usize,
    num_cores: usize,
    base_sequence: u64,
    outcome_dir: &Path,
) -> crate::Result<Vec<WriteEvent>> {
    let records = wal.replay_mmap_from(from_lsn)?;
    let outcomes = TsOutcomeIndex::load(outcome_dir)?;
    convert_records_to_events(
        &records,
        from_lsn,
        core_id,
        num_cores,
        base_sequence,
        &outcomes,
        &mut |reference| wal.fetch_stream_content(reference),
    )
}

/// Convert WAL records to WriteEvents, filtering by core affinity. A stream
/// marker's events come from the content its chunk records hold: from
/// `records`, else through `fetch`.
fn convert_records_to_events(
    records: &[nodedb_wal::WalRecord],
    from_lsn: Lsn,
    core_id: usize,
    num_cores: usize,
    base_sequence: u64,
    outcomes: &TsOutcomeIndex,
    fetch: &mut ChunkFetch<'_>,
) -> crate::Result<Vec<WriteEvent>> {
    let mut contents = StreamContents::new(records, fetch);
    let mut events = Vec::new();
    let mut sequence = base_sequence;
    let mut numbering = crate::event::record_numbering::RecordNumbering::new();

    // Collection tombstones shadow any prior write in the same stream.
    // Extract once, then drop events whose `(tenant, collection, lsn)`
    // is covered.
    let tombstones = nodedb_wal::extract_tombstones(records)?;

    for record in records {
        let vshard_id = record.header.vshard_id as usize;
        let target_core = if num_cores > 0 {
            vshard_id % num_cores
        } else {
            0
        };
        if target_core != core_id {
            continue;
        }

        // A single WAL record may expand to multiple WriteEvents: a
        // `TransactionRedo` (Calvin cross-shard commit) decomposes into one event
        // per write sub-op. Raw Put/Delete records still yield at most one.
        // Numbered before the tombstone filter, as the producer numbered them.
        let mut record_events = record_events(record, outcomes, &mut contents, &mut sequence)?;
        for event in &mut record_events {
            numbering.stamp(event);
        }
        for event in record_events {
            if tombstones.is_tombstoned(
                record.header.database_id,
                event.tenant_id.as_u64(),
                &event.collection,
                event.lsn.as_u64(),
            ) {
                continue;
            }
            events.push(event);
        }
    }

    trace!(
        core_id,
        from_lsn = from_lsn.as_u64(),
        total_records = records.len(),
        events_produced = events.len(),
        "WAL replay to events complete"
    );

    Ok(events)
}

/// Convert a single WAL record into its WriteEvents. Most records map to zero
/// (types with no Event-Plane mapping, e.g. VectorParams, Checkpoint) or one
/// (raw Put/Delete). A `TransactionRedo` — the durable payload of a Calvin
/// cross-shard commit — decomposes into one event per write sub-op, so triggers,
/// CDC, and change streams fire on restart exactly as they did on the forward
/// path.
fn record_events(
    record: &WalRecord,
    outcomes: &TsOutcomeIndex,
    contents: &mut StreamContents<'_, '_, '_>,
    sequence: &mut u64,
) -> crate::Result<Vec<WriteEvent>> {
    let Some(record_type) = RecordType::from_raw(record.logical_record_type()) else {
        return Ok(Vec::new());
    };
    match row_kind(record_type) {
        Some(kind) => row_record_events(record, kind, outcomes, contents, sequence),
        None => Ok(Vec::new()),
    }
}

/// [`record_events`] of `record` read alone, with an empty install-outcome
/// store.
#[cfg(test)]
fn record_events_alone(record: &WalRecord, sequence: &mut u64) -> crate::Result<Vec<WriteEvent>> {
    let mut fetch = |_: &crate::wal::RedoStreamRef| -> crate::Result<Option<Vec<u8>>> { Ok(None) };
    let records = std::slice::from_ref(record);
    let mut contents = StreamContents::new(records, &mut fetch);
    record_events(record, &TsOutcomeIndex::default(), &mut contents, sequence)
}

/// [`record_events_alone`], which must succeed.
#[cfg(test)]
fn record_to_events(record: &WalRecord, sequence: &mut u64) -> Vec<WriteEvent> {
    record_events_alone(record, sequence).expect("events")
}

/// The events of one row-write record.
///
/// Every row write stores the source its write ran with. A record without one
/// cannot say whether its triggers may fire, so it rebuilds no event.
///
/// A raw edge record is an autocommit edge write's pre-dispatch record. The
/// edge version its write group journals rebuilds the write's event, at the
/// ordinal the live write used, so the raw record rebuilds none.
fn row_record_events(
    record: &WalRecord,
    kind: RowRecord,
    outcomes: &TsOutcomeIndex,
    contents: &mut StreamContents<'_, '_, '_>,
    sequence: &mut u64,
) -> crate::Result<Vec<WriteEvent>> {
    if matches!(kind, RowRecord::Put | RowRecord::Delete) && is_edge_record(&record.payload) {
        return Ok(Vec::new());
    }
    let Some(source) = EventSource::from_wal_code(record.event_source()) else {
        error!(
            lsn = record.header.lsn,
            record_type = record.logical_record_type(),
            code = record.event_source(),
            "WAL replay: a row-write record carries no event source; no event rebuilt"
        );
        return Ok(Vec::new());
    };
    let sources = match kind {
        RowRecord::Redo => RowSources::committed_redo(source),
        RowRecord::Put
        | RowRecord::Delete
        | RowRecord::Group
        | RowRecord::LabelSet
        | RowRecord::LabelRemove
        | RowRecord::Timeseries => RowSources::uniform(source),
    };
    let scope = ReplayScope {
        tenant_id: TenantId::new(record.header.tenant_id),
        // `database_id` is part of the WAL envelope. Every WAL writer stamps
        // the request database.
        database_id: DatabaseId::new(record.header.database_id),
        vshard_id: VShardId::new(record.header.vshard_id),
        lsn: Lsn::new(record.header.lsn),
        sources,
        commit_hlc: (record.header.commit_hlc != 0).then_some(record.header.commit_hlc),
    };
    match kind {
        RowRecord::Redo => {
            let redo = crate::wal::RedoRecord::from_bytes(&record.payload)?;
            // A stream marker's rows sit in its chunk records. Chunks below
            // the oldest retained segment belong to a marker every engine
            // checkpointed, whose events no catch-up reads again.
            let redo = match crate::wal::RedoStreamRef::of_marker(&redo)? {
                Some(reference) => match contents.installed(&redo, &reference)? {
                    Some(installed) => installed,
                    None => return Ok(Vec::new()),
                },
                None => redo,
            };
            decompose_redo_to_events(redo, &scope, outcomes, sequence)
        }
        RowRecord::Group => crate::event::wal_replay_group::group_record_events(
            &record.payload,
            &scope,
            outcomes,
            sequence,
        ),
        RowRecord::Put
        | RowRecord::Delete
        | RowRecord::LabelSet
        | RowRecord::LabelRemove
        | RowRecord::Timeseries => {
            single_row_events(kind, &record.payload, &scope, outcomes, sequence)
        }
    }
}

/// The events of one payload of `kind` that is not a redo record: one row, or
/// a timeseries ingest's rows. A redo payload is decomposed by the caller.
pub(super) fn single_row_events(
    kind: RowRecord,
    payload: &[u8],
    scope: &ReplayScope,
    outcomes: &TsOutcomeIndex,
    sequence: &mut u64,
) -> crate::Result<Vec<WriteEvent>> {
    if let RowRecord::Timeseries = kind {
        return Ok(
            crate::event::wal_replay_timeseries::replayed_timeseries_events(
                payload, scope, outcomes, sequence,
            ),
        );
    }
    let event = match kind {
        RowRecord::Timeseries => None,
        RowRecord::Put => parse_put_record(payload, scope, sequence)?,
        RowRecord::Delete => parse_delete_record(payload, scope, sequence),
        RowRecord::LabelSet => parse_graph_node_label_record(payload, true, scope, sequence),
        RowRecord::LabelRemove => parse_graph_node_label_record(payload, false, scope, sequence),
        RowRecord::Redo | RowRecord::Group => {
            warn!(
                lsn = scope.lsn.as_u64(),
                "WAL replay: a sub-record is itself a redo or group record; skipped"
            );
            None
        }
    };
    Ok(event.into_iter().collect())
}

/// Decompose a `TransactionRedo` record into per-sub-op WriteEvents.
///
/// Each `RedoSubRecord` carries its engine's own `record_type` and a payload in
/// that engine's exact per-op WAL shape (the same encoders the autocommit path
/// uses). Each sub-op goes through the same single-row parsers as its raw
/// counterpart, under the enclosing record's `scope`: its LSN (the
/// watermark-dedup key), its tenant, vShard and database, and the row sources
/// of a committed redo. A sub-op type with no Event-Plane mapping (VectorPut,
/// SpatialPut, …) yields no event and does not touch `sequence`.
///
/// A malformed sub-op returns an error without publishing partial events.
fn decompose_redo_to_events(
    redo: crate::wal::RedoRecord,
    scope: &ReplayScope,
    outcomes: &TsOutcomeIndex,
    sequence: &mut u64,
) -> crate::Result<Vec<WriteEvent>> {
    let mut next_sequence = *sequence;
    // A row the record lists in its row sources (a trigger body's write)
    // carries that source, as the live install emits it.
    let rows = crate::wal::RowSourceIndex::new(&redo.row_sources);
    let mut events = Vec::new();
    for sub in redo.ops {
        let Some(record_type) = RecordType::from_raw(sub.record_type) else {
            continue;
        };
        // A clone copy changes nothing a reader of the clone sees, so it
        // emits no event, as its install emits none.
        if record_type == RecordType::Put
            && crate::wal::DocumentPutRedo::decode(&sub.payload).is_some_and(|put| put.clone_copy)
        {
            continue;
        }
        // A RESTORE's columnar key, ended timeseries partition, series
        // catalog and spatial SRID emit no row event, as their installs emit
        // none: a columnar key publishes through the record's change entries.
        if record_type == RecordType::TimeseriesBatch
            && (crate::wal::ColumnarRestoreRedo::decode(&sub.payload).is_some()
                || crate::wal::TimeseriesEndedPartitionRedo::decode(&sub.payload).is_some()
                || crate::wal::TimeseriesSeriesCatalogRedo::decode(&sub.payload).is_some()
                || crate::wal::SpatialSridRedo::decode(&sub.payload).is_some())
        {
            continue;
        }
        if let Some(kind) = row_kind(record_type) {
            events.extend(single_row_events(
                kind,
                &sub.payload,
                scope,
                outcomes,
                &mut next_sequence,
            )?);
        }
    }
    apply_committed_row_metadata(&mut events, &rows, &redo.row_changes, scope);
    // The messages the transaction's bodies published follow its rows, as
    // the install emits them.
    events.extend(crate::event::topic::committed::replayed_publish_events(
        &redo.publishes,
        scope,
        &mut next_sequence,
    ));
    *sequence = next_sequence;
    Ok(events)
}

/// Give the events of a committed transaction's rows their net kinds and
/// sources.
///
/// A record that names its rows gives each one its net kind: a put of a
/// committed row is an update, and a row the transaction inserted and
/// deleted emits nothing, as the live install emits them. A row listed in
/// `rows` carries its listed source.
pub(super) fn apply_committed_row_metadata(
    events: &mut Vec<WriteEvent>,
    rows: &crate::wal::RowSourceIndex,
    changes: &[crate::wal::RedoRowChange],
    scope: &ReplayScope,
) {
    if !changes.is_empty() {
        apply_net_kinds(events, changes);
    }
    if !rows.is_empty() {
        for event in events.iter_mut() {
            if let Some(listed) = rows.source_of(&event.collection, event.row_id.as_str()) {
                event.source = scope.sources.other.committed_row_override(listed);
            }
        }
    }
}

/// Rewrite `events` to the net kinds `changes` name.
fn apply_net_kinds(events: &mut Vec<WriteEvent>, changes: &[crate::wal::RedoRowChange]) {
    use crate::event::types::WriteOp;
    use crate::wal::RedoRowKind;
    let kinds: std::collections::HashMap<(&str, &str), RedoRowKind> = changes
        .iter()
        .map(|change| {
            (
                (change.collection.as_str(), change.row.as_str()),
                change.kind,
            )
        })
        .collect();
    events.retain_mut(|event| {
        if !event.op.is_data_event() {
            return true;
        }
        match kinds.get(&(event.collection.as_ref(), event.row_id.as_str())) {
            Some(RedoRowKind::NoChange) => false,
            Some(RedoRowKind::Update) if matches!(event.op, WriteOp::Insert) => {
                event.op = WriteOp::Update;
                true
            }
            _ => true,
        }
    });
}

#[cfg(test)]
#[path = "wal_replay_tests.rs"]
mod tests;
