// SPDX-License-Identifier: BUSL-1.1

//! Replay arm for `RecordType::SyncSeqAdvance`: monotonically advance the
//! per-core sync HWM maps from WAL records.
//!
//! Mirrors the surrogate alloc replay pattern in
//! `wal/replay/surrogate/alloc.rs`: iterate records, decode the fixed-width
//! payload, fold into in-memory maps with max-wins semantics, and return the
//! populated maps to the caller for installation onto `CoreLoop` state.

use std::collections::HashMap;

use nodedb_wal::WalRecord;
use nodedb_wal::record::RecordType;
use nodedb_wal::record::SyncSeqAdvancePayload;

/// Reconstructed sync HWM state produced by replaying WAL records.
///
/// Handed to the caller (e.g. `spawn_core`) which installs the maps onto the
/// freshly-opened `CoreLoop` before the core enters its event loop.
#[derive(Debug, Default, Clone)]
pub struct SyncHwmReplayMaps {
    /// Max `seq` seen per `(producer_id, stream_id)`.
    pub sync_hwm: HashMap<(u64, u64), u64>,
    /// Max `epoch` seen per `producer_id`.
    pub producer_epoch_floor: HashMap<u64, u64>,
}

/// Statistics returned by [`replay_sync_hwm_records`].
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct SyncHwmReplayStats {
    /// Number of `SyncSeqAdvance` records processed.
    pub records: usize,
}

/// Apply a single decoded [`SyncSeqAdvancePayload`] into the mutable maps.
///
/// Uses max-wins semantics: the HWM and epoch floor can only move forward.
/// Called by [`replay_sync_hwm_records`] for each `SyncSeqAdvance` record and
/// also directly from tests.
pub fn apply_sync_seq_advance(payload: &SyncSeqAdvancePayload, maps: &mut SyncHwmReplayMaps) {
    // Advance seq HWM: max(current, payload.seq).
    let hwm_entry = maps
        .sync_hwm
        .entry((payload.producer_id, payload.stream_id))
        .or_insert(0);
    if payload.seq > *hwm_entry {
        *hwm_entry = payload.seq;
    }

    // Advance epoch floor: max(current, payload.epoch).
    let epoch_entry = maps
        .producer_epoch_floor
        .entry(payload.producer_id)
        .or_insert(0);
    if payload.epoch > *epoch_entry {
        *epoch_entry = payload.epoch;
    }
}

/// Replay every `SyncSeqAdvance` record in `records`, folding payloads into the
/// returned [`SyncHwmReplayMaps`] with max-wins semantics.
///
/// Run once at startup before the core enters its event loop so
/// post-restart deduplication is correct. Other record types are ignored
/// (this pass is deliberately narrow — surrogate replay and engine WAL replay
/// are separate passes).
pub fn replay_sync_hwm_records(
    records: &[WalRecord],
) -> crate::Result<(SyncHwmReplayMaps, SyncHwmReplayStats)> {
    let mut maps = SyncHwmReplayMaps::default();
    let mut stats = SyncHwmReplayStats::default();

    for record in records {
        let raw = record.logical_record_type();
        let Some(rt) = RecordType::from_raw(raw) else {
            continue;
        };
        match rt {
            RecordType::SyncSeqAdvance => {
                let payload = SyncSeqAdvancePayload::from_bytes(&record.payload)
                    .map_err(crate::Error::Wal)?;
                apply_sync_seq_advance(&payload, &mut maps);
                stats.records += 1;
            }
            RecordType::Noop
            | RecordType::Put
            | RecordType::Delete
            | RecordType::VectorPut
            | RecordType::VectorDelete
            | RecordType::VectorParams
            | RecordType::VectorIndexDrop
            | RecordType::VectorDirectUpsert
            | RecordType::VectorDirectDelete
            | RecordType::VectorDirectUpdate
            | RecordType::VectorDirectTruncate
            | RecordType::ColumnarTruncate
            | RecordType::TimeseriesTruncate
            | RecordType::VectorResolvedDirectWrite
            | RecordType::SparseVectorPut
            | RecordType::SparseVectorDelete
            | RecordType::MultiVectorPut
            | RecordType::MultiVectorDelete
            | RecordType::CrdtDelta
            // CrdtListOp / CrdtDocOp carry no sync HWM data; not relevant to
            // this idempotency replay pass.
            | RecordType::CrdtListOp
            | RecordType::CrdtDocOp
            | RecordType::TimeseriesBatch
            | RecordType::LogBatch
            | RecordType::ArrayPut
            | RecordType::ArrayDelete
            | RecordType::ArrayFlush
            | RecordType::Transaction
            | RecordType::TransactionRedo
            | RecordType::Checkpoint
            | RecordType::CollectionTombstoned
            | RecordType::TimeAnchor
            | RecordType::TemporalPurge
            | RecordType::SurrogateAlloc
            | RecordType::SurrogateBindBatch
            | RecordType::FtsIndex
            | RecordType::FtsDelete
            | RecordType::SpatialPut
            | RecordType::SpatialDelete
            | RecordType::GraphNodeLabelSet
            | RecordType::GraphNodeLabelRemove
            // WriteAborted carries only a refused write's LSN, no sync HWM.
            | RecordType::WriteAborted
            // ProposalApplied carries only an applied Raft proposal's identity.
            | RecordType::ProposalApplied
            // ChangePosition carries only a replicated log position.
            | RecordType::ChangePosition
            | RecordType::RestorePoint
            // None of these carries a sync HWM.
            | RecordType::GraphEdgeCut
            | RecordType::SnapshotInstalled
            | RecordType::WriteGroup
            | RecordType::RedoChunk
            | RecordType::RedoStreamRef
            | RecordType::RedoBoundary
            | RecordType::DocumentIndexBuild
            | RecordType::DocumentIndexRetire => {}
        }
    }

    Ok((maps, stats))
}

#[cfg(test)]
#[path = "advance_tests.rs"]
mod tests;
