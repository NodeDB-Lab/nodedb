// SPDX-License-Identifier: BUSL-1.1

//! Dispatch loop for replaying `SurrogateAlloc` / `SurrogateBindBatch` WAL
//! records.

use nodedb_types::{DatabaseId, TenantId};
use nodedb_wal::record::{RecordType, SurrogateBindBatchPayload};
use nodedb_wal::{TombstoneSet, WalRecord};

use crate::control::security::catalog::SystemCatalog;
use crate::control::surrogate::SurrogateRegistryHandle;

use super::{apply_surrogate_alloc, apply_surrogate_bind_batch};

/// Replay every `SurrogateAlloc` and `SurrogateBindBatch` record in `records`
/// into the live `SurrogateRegistry` + `SystemCatalog`. Run once at
/// startup, after the registry has been seeded from the catalog hwm row
/// and after the catalog has been opened — replay then advances both
/// past the WAL's tail so any binding emitted before the crash is
/// durable on the next allocation.
///
/// `tombstones` gates the bind arm exactly as it gates every engine arm: a
/// collection dropped at or after a bind's LSN had its `(pk → surrogate)` rows
/// deleted from the catalog, and re-writing them here would resurrect
/// pre-drop identities into a collection that has since been recreated —
/// making a fresh row's PK resolve to a dead surrogate.
///
/// The alloc arm is deliberately NOT gated: it carries no collection to gate
/// on, and its only effect is raising the allocator watermark, which must
/// happen whether or not the collection it was allocated for still exists.
pub fn replay_surrogate_records(
    records: &[WalRecord],
    catalog: &SystemCatalog,
    registry: &SurrogateRegistryHandle,
    tombstones: &TombstoneSet,
) -> crate::Result<ReplayStats> {
    let mut stats = ReplayStats::default();
    for record in records {
        let raw = record.logical_record_type();
        let Some(rt) = RecordType::from_raw(raw) else {
            continue;
        };
        match rt {
            RecordType::SurrogateAlloc => {
                apply_surrogate_alloc(&record.payload, registry)?;
                stats.allocs += 1;
            }
            RecordType::SurrogateBindBatch => {
                let db = DatabaseId::new(record.header.database_id);
                let tenant = TenantId::new(record.header.tenant_id);
                let batch = SurrogateBindBatchPayload::from_bytes(&record.payload)
                    .map_err(crate::Error::Wal)?;
                // A bind batch names its collection by the bare catalog name.
                if tombstones.is_key_tombstoned(
                    nodedb_types::CollectionKey::from_bare(db, &batch.collection),
                    record.header.tenant_id,
                    record.header.lsn,
                ) {
                    stats.binds_skipped += batch.entries.len();
                    continue;
                }
                stats.binds += apply_surrogate_bind_batch(&batch, db, tenant, catalog, registry)?;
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
            // CrdtListOp carries no surrogate; the list ops it replays never
            // read `surrogate` (see `CrdtOp::ListInsert`/`ListDelete`/
            // `ListMove`'s dispatch arms, all `surrogate: _`).
            | RecordType::CrdtListOp
            // CrdtDocOp carries the row's own surrogate, but that surrogate was
            // allocated upstream and made durable via SurrogateAlloc/BindBatch — this
            // record never allocates one, so it does not advance the hwm here.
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
            // SyncSeqAdvance: not relevant to surrogate replay; the sync
            // idempotency replay pass handles HWM reconstruction.
            | RecordType::SyncSeqAdvance
            | RecordType::FtsIndex
            | RecordType::FtsDelete
            | RecordType::SpatialPut
            | RecordType::SpatialDelete
            | RecordType::GraphNodeLabelSet
            | RecordType::GraphNodeLabelRemove
            // WriteAborted only names a refused write's LSN; the record it
            // names is already gone from this stream (the replay source drops
            // it), and the marker itself binds no surrogate.
            | RecordType::WriteAborted
            // ProposalApplied only names an applied Raft proposal.
            | RecordType::ProposalApplied
            // ChangePosition only names a replicated log position.
            | RecordType::ChangePosition
            | RecordType::RestorePoint
            // An edge cut hides edge versions and binds no surrogate.
            | RecordType::GraphEdgeCut
            // A snapshot install marker names a group, not a surrogate.
            | RecordType::SnapshotInstalled
            // A write group carries row images, whose surrogates were bound
            // before the write that stored them.
            | RecordType::WriteGroup
            // A redo chunk holds stream bytes; its final record binds nothing
            // the carried identities did not bind first.
            | RecordType::RedoChunk
            // A stream reference names chunks and binds nothing.
            | RecordType::RedoStreamRef
            // A commit boundary names a redo's reads and binds nothing.
            | RecordType::RedoBoundary
            // A document index build or purge derives entries from rows
            // whose surrogates are already bound.
            | RecordType::DocumentIndexBuild
            | RecordType::DocumentIndexRetire => {}
        }
    }
    Ok(stats)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct ReplayStats {
    pub allocs: usize,
    /// Bindings applied, counted per `(surrogate, pk)` entry, not per record.
    pub binds: usize,
    /// Bindings skipped because their collection was dropped at or after the
    /// record's LSN.
    pub binds_skipped: usize,
}

#[cfg(test)]
#[path = "dispatch_tests.rs"]
mod tests;
