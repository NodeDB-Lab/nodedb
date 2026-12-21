// SPDX-License-Identifier: BUSL-1.1

//! How many system-time ordinals a replicated write stamps.

#![deny(clippy::wildcard_enum_match_arm)]

use super::replicated_write::ReplicatedWrite;

impl ReplicatedWrite {
    /// The run of system-time ordinals the data group's leader reserves for
    /// this write, `None` for a write that lands no row version.
    ///
    /// - A columnar insert stamps one ordinal per row, so two versions of a
    ///   key in one batch stay distinct.
    /// - Every other write of rows stamps one ordinal: every version it
    ///   lands takes it, as one statement takes one system time. That holds
    ///   for document, CRDT, columnar UPDATE / DELETE / TRUNCATE, timeseries,
    ///   KV, array, vector, FTS, spatial, and edge writes, and for a
    ///   transaction redo, whose KV rows, timeseries batches, and array cells
    ///   take it. A session redo's stamped versions take at least it
    ///   (`wal::redo::stamp_floor`).
    /// - A write that lands no row version (a schema or index change, a
    ///   barrier, a topic message, a surrogate bind, a Calvin read relay, a
    ///   redo chunk the final redo entry installs) reserves none.
    ///
    /// Every replica stamps the entry's ordinal, so every replica, and every
    /// replay of every replica's records, writes the same version keys.
    ///
    /// The match is exhaustive, so a new variant decides by name whether it
    /// stamps system time.
    pub fn system_ordinal_span(&self) -> Option<usize> {
        match self {
            Self::ColumnarIngest {
                payload,
                surrogates,
                ..
            } => Some(columnar_rows(payload, surrogates.len())),
            Self::ColumnarBulkDml { .. }
            | Self::ColumnarBulkDmlResolved { .. }
            | Self::ColumnarBulkDmlResolvedChecked { .. }
            | Self::ColumnarTruncate { .. }
            | Self::PointPut { .. }
            | Self::PointPutIfVersion { .. }
            | Self::PointInsert { .. }

            | Self::PointDelete { .. }
            | Self::PointUpdate { .. }
            | Self::DocUpsert { .. }
            | Self::DocBatchUpsert { .. }
            | Self::DocBatchInsert { .. }
            | Self::DocTruncate { .. }
            | Self::BulkDml { .. }
            | Self::ApplyBalanceDelta { .. }
            | Self::DocumentResolvedWrite { .. }
            | Self::MergeApply { .. }
            | Self::UpdateFromJoinApply { .. }
            | Self::CrdtApply { .. }
            | Self::CrdtApplyFenced { .. }
            | Self::CrdtApplyAuthenticated { .. }
            | Self::CrdtImportCollection { .. }
            | Self::CrdtListInsert { .. }
            | Self::CrdtListDelete { .. }
            | Self::CrdtListMove { .. }
            | Self::CrdtDocUpsert { .. }
            | Self::CrdtDocDelete { .. }
            | Self::CrdtDocTruncate { .. }
            | Self::CrdtDocDeleteMany { .. }
            | Self::TimeseriesIngest { .. }
            | Self::TimeseriesTruncate { .. }
            | Self::TimeseriesAggregateRefresh { .. }
            | Self::TransactionRedo { .. }
            | Self::ArrayOp { .. }
            | Self::ArrayCellPut { .. }
            | Self::ArrayCellDelete { .. }
            | Self::VectorInsert { .. }
            | Self::VectorBatchInsert { .. }
            | Self::VectorDelete { .. }
            | Self::SparseInsert { .. }
            | Self::SparseDelete { .. }
            | Self::MultiVectorInsert { .. }
            | Self::MultiVectorDelete { .. }
            | Self::DeleteBySurrogate { .. }
            | Self::DirectUpsert { .. }
            | Self::VectorDirectDelete { .. }
            | Self::VectorDirectTruncate { .. }
            | Self::VectorDirectUpdate { .. }
            | Self::VectorResolvedDirectWrite { .. }
            | Self::FtsIndex { .. }
            | Self::FtsDelete { .. }
            | Self::SpatialInsert { .. }
            | Self::SpatialDelete { .. }
            | Self::EdgePut { .. }
            | Self::EdgeDelete { .. }
            | Self::SetNodeLabels { .. }
            | Self::RemoveNodeLabels { .. }
            | Self::EdgePutBatch { .. }
            | Self::EdgeDeleteBatch { .. }
            | Self::KvPut { .. }
            | Self::KvDelete { .. }
            | Self::KvInsert { .. }
            | Self::KvInsertOnConflictUpdate { .. }
            | Self::KvBatchPut { .. }
            | Self::KvBatchPutEntryTtls { .. }
            | Self::KvExpire { .. }
            | Self::KvPersist { .. }
            | Self::KvIncr { .. }
            | Self::KvIncrFloat { .. }
            | Self::KvCas { .. }
            | Self::KvGetSet { .. }
            | Self::KvFieldSet { .. }
            | Self::KvTransfer { .. }
            | Self::KvTransferItem { .. }
            | Self::KvTruncate { .. }
            | Self::KvResolvedWrite { .. } => Some(1),
            Self::CalvinReadResult { .. }
            | Self::CalvinReadTimeout { .. }
            | Self::CalvinFrozenReply { .. }
            | Self::CalvinSequenceEffects { .. }
            | Self::CutBarrier { .. }
            | Self::MirrorSeal { .. }
            | Self::TopicPublish { .. }
            | Self::SurrogateBind { .. }
            | Self::ArraySchema { .. }
            | Self::RedoChunk { .. }
            | Self::RedoAbandon { .. }
            // A purge removes versions. A conversion rewrites each version
            // under the system time it holds.
            | Self::TenantPurge { .. }
            | Self::CollectionConvert { .. }
            | Self::RetentionDrop { .. }
            | Self::TimeseriesAggregateImage { .. }
            | Self::SetVectorParams { .. }
            | Self::DropVectorIndex { .. }
            | Self::KvRegisterSortedIndex { .. }
            | Self::KvDropSortedIndex { .. }
            | Self::KvRegisterIndex { .. }
            | Self::KvDropIndex { .. }
            // A build indexes each version at the system time it holds, and
            // a purge removes entries. Neither stamps a version.
            | Self::DocIndexBuild { .. }
            | Self::DocIndexRetire { .. }
            | Self::ConstraintChange { .. }
            // A sync refusal moves a stream mark and lands no version.
            | Self::SyncRefuse { .. } => None,
        }
    }
}

impl ReplicatedWrite {
    /// The ordinal the leader's clock must pass before it reserves this
    /// write's run, `0` for none.
    ///
    /// A TTL reap ends the reaped version at the last ordinal of its expiry
    /// millisecond. The leader folds that ordinal first, so the write's own
    /// ordinal, and every later write's, lies above the version's end.
    pub fn ordinal_floor(&self) -> i64 {
        let Self::KvResolvedWrite { mutations, .. } = self else {
            return 0;
        };
        mutations
            .iter()
            .filter_map(|mutation| match mutation {
                super::KvResolvedMutationWire::Reap { expire_at_ms, .. } => {
                    Some(nodedb_types::ms_to_ordinal_upper(
                        i64::try_from(*expire_at_ms).unwrap_or(i64::MAX),
                    ))
                }
                super::KvResolvedMutationWire::Put { .. }
                | super::KvResolvedMutationWire::Rewrite { .. }
                | super::KvResolvedMutationWire::Delete { .. }
                | super::KvResolvedMutationWire::Expire { .. }
                | super::KvResolvedMutationWire::Persist { .. } => None,
            })
            .max()
            .unwrap_or(0)
    }
}

/// The rows of a columnar insert payload: one per surrogate when the write
/// carries them, else the length of the MessagePack row array, else one row
/// (the payload is a single row object).
pub(crate) fn columnar_rows(payload: &[u8], surrogates: usize) -> usize {
    if surrogates > 0 {
        return surrogates;
    }
    nodedb_query::msgpack_scan::array_header(payload, 0).map_or(1, |(len, _)| len)
}

#[cfg(test)]
#[path = "system_span_tests.rs"]
mod tests;
