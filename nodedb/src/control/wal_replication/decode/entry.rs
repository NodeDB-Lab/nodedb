// SPDX-License-Identifier: BUSL-1.1

//! Entry point: decode a committed `ReplicatedEntry` into a `PhysicalPlan`.
//!
//! `to_physical_plan` groups variants by `PhysicalPlan` family and delegates to
//! a per-engine `decode_arm`, exhaustively. Shared helpers live in [`super::ctx`].

use super::super::types::{ReplicatedEntry, ReplicatedWrite};
use super::ctx::DecodeCtx;
use super::{
    entry_array, entry_columnar_family, entry_crdt, entry_document, entry_graph, entry_kv, vector,
};
use crate::bridge::envelope::PhysicalPlan;
use crate::control::surrogate::{SurrogateAssigner, bind_plan_identities};
use crate::types::{DatabaseId, TenantId, VShardId};

/// Decoded `(tenant, vshard, plan, resolved_now_ms)` for a committed entry.
/// `resolved_now_ms` is the instant decided once for the write, stamped onto
/// the request so every replica installs the same value: a TTL-bearing KV
/// write's `expire_at_ms`, the instant its proposer read, and a timeseries
/// ingest's stamp, the millisecond of the ordinal the entry's leader
/// assigned. `None` for every other write.
pub type DecodedEntry = (TenantId, VShardId, PhysicalPlan, Option<u64>);

/// Decodes a committed entry and binds every surrogate it carries.
///
/// Returns `None` if the data is not a valid ReplicatedEntry (e.g., ConfChange
/// or no-op). `bind_plan_identities` installs each carried surrogate through
/// `assigner` and never re-allocates. A write that carries
/// `Surrogate::ZERO` is refused.
pub fn from_replicated_entry(
    data: &[u8],
    assigner: &SurrogateAssigner,
) -> crate::Result<Option<DecodedEntry>> {
    let Some((database_id, (tenant_id, vshard_id, mut plan, resolved_now_ms))) =
        decode_with_database(data)?
    else {
        return Ok(None);
    };
    bind_plan_identities(assigner, database_id, tenant_id, &mut plan)?;
    Ok(Some((tenant_id, vshard_id, plan, resolved_now_ms)))
}

/// Decodes a committed entry into its plan without binding any identity.
///
/// A read-only classification uses it, such as `plan_writes_user_data` on the
/// apply loop. Applying the plan requires [`from_replicated_entry`].
/// Returns `None` if the data is not a valid ReplicatedEntry.
pub fn decode_replicated_entry(data: &[u8]) -> crate::Result<Option<DecodedEntry>> {
    Ok(decode_with_database(data)?.map(|(_, decoded)| decoded))
}

/// Shared body of both decodes: the entry's database and its decoded plan.
fn decode_with_database(data: &[u8]) -> crate::Result<Option<(DatabaseId, DecodedEntry)>> {
    let entry = match ReplicatedEntry::from_bytes(data) {
        Some(e) => e,
        None => return Ok(None),
    };
    decode_parsed_entry(&entry)
}

/// Decodes an entry already parsed from its bytes into its database and its
/// plan, without binding any identity. `None` for an array CRDT op or array
/// schema, which the distributed applier handles before any plan exists.
pub fn decode_parsed_entry(
    entry: &ReplicatedEntry,
) -> crate::Result<Option<(DatabaseId, DecodedEntry)>> {
    // Array CRDT variants are handled by the distributed applier before this call.
    match &entry.write {
        ReplicatedWrite::ArrayOp { .. } | ReplicatedWrite::ArraySchema { .. } => {
            return Ok(None);
        }
        _ => {}
    }
    let tenant_id = TenantId::new(entry.tenant_id);
    // `0` decodes to `DatabaseId::DEFAULT`.
    let database_id = DatabaseId::new(entry.database_id);
    let ctx = DecodeCtx {
        database_id,
        tenant_id,
        vshard_id: entry.vshard_id,
    };
    let (plan, resolved_now_ms) = to_physical_plan(&entry.write, &ctx)?;
    // A timeseries ingest stamps the millisecond of its leader's ordinal, the
    // clock a pinned cut folds into. Mutating KV entries that carry no explicit
    // proposer instant likewise inherit the leader ordinal's millisecond so
    // replicas never diverge on delta KV expiry checks. An entry no leader
    // stamped keeps the proposer's instant.
    let resolved_now_ms = match (&entry.write, entry.carried_system_ordinal()) {
        (ReplicatedWrite::TimeseriesIngest { .. }, Some(ordinal)) => {
            u64::try_from(nodedb_types::ordinal_to_ms(ordinal)).ok()
        }
        (write, Some(ordinal))
            if resolved_now_ms.is_none()
                && write.system_ordinal_span().is_some()
                && matches!(plan, PhysicalPlan::Kv(_)) =>
        {
            u64::try_from(nodedb_types::ordinal_to_ms(ordinal)).ok()
        }
        _ => resolved_now_ms,
    };
    Ok(Some((
        database_id,
        (
            tenant_id,
            VShardId::new(entry.vshard_id),
            plan,
            resolved_now_ms,
        ),
    )))
}

/// Convert a ReplicatedWrite back into a PhysicalPlan, alongside `resolved_now_ms`
/// (see [`DecodedEntry`]).
fn to_physical_plan(
    write: &ReplicatedWrite,
    ctx: &DecodeCtx,
) -> crate::Result<(PhysicalPlan, Option<u64>)> {
    match write {
        // Document family (`PhysicalPlan::Document`).
        ReplicatedWrite::PointPut { .. }
        | ReplicatedWrite::PointPutIfVersion { .. }
        | ReplicatedWrite::PointInsert { .. }
        | ReplicatedWrite::PointDelete { .. }
        | ReplicatedWrite::PointUpdate { .. }
        | ReplicatedWrite::DocUpsert { .. }
        | ReplicatedWrite::DocBatchUpsert { .. }
        | ReplicatedWrite::DocBatchInsert { .. }
        | ReplicatedWrite::DocTruncate { .. }
        | ReplicatedWrite::BulkDml { .. }
        | ReplicatedWrite::ApplyBalanceDelta { .. }
        | ReplicatedWrite::DocumentResolvedWrite { .. }
        | ReplicatedWrite::MergeApply { .. }
        | ReplicatedWrite::UpdateFromJoinApply { .. }
        | ReplicatedWrite::DocIndexBuild { .. }
        | ReplicatedWrite::DocIndexRetire { .. } => {
            Ok((entry_document::decode_arm(ctx, write)?, None))
        }
        // The full `Vector*` variant family dispatches to one helper — see
        // `vector::decode_arm`'s doc.
        ReplicatedWrite::VectorInsert { .. }
        | ReplicatedWrite::VectorBatchInsert { .. }
        | ReplicatedWrite::VectorDelete { .. }
        | ReplicatedWrite::SetVectorParams { .. }
        | ReplicatedWrite::DropVectorIndex { .. }
        | ReplicatedWrite::SparseInsert { .. }
        | ReplicatedWrite::SparseDelete { .. }
        | ReplicatedWrite::MultiVectorInsert { .. }
        | ReplicatedWrite::MultiVectorDelete { .. }
        | ReplicatedWrite::DeleteBySurrogate { .. }
        | ReplicatedWrite::DirectUpsert { .. }
        | ReplicatedWrite::VectorDirectDelete { .. }
        | ReplicatedWrite::VectorDirectTruncate { .. }
        | ReplicatedWrite::VectorDirectUpdate { .. }
        | ReplicatedWrite::VectorResolvedDirectWrite { .. } => {
            Ok((vector::decode_arm(ctx, write)?, None))
        }
        // CRDT family (`PhysicalPlan::Crdt`).
        ReplicatedWrite::CrdtApply { .. }
        | ReplicatedWrite::CrdtApplyFenced { .. }
        | ReplicatedWrite::CrdtApplyAuthenticated { .. }
        | ReplicatedWrite::CrdtImportCollection { .. }
        | ReplicatedWrite::CrdtListInsert { .. }
        | ReplicatedWrite::CrdtListDelete { .. }
        | ReplicatedWrite::CrdtListMove { .. }
        | ReplicatedWrite::CrdtDocUpsert { .. }
        | ReplicatedWrite::CrdtDocDelete { .. }
        | ReplicatedWrite::CrdtDocTruncate { .. }
        | ReplicatedWrite::CrdtDocDeleteMany { .. }
        | ReplicatedWrite::ConstraintChange { .. } => {
            Ok((entry_crdt::decode_arm(ctx, write)?, None))
        }
        // Graph family (`PhysicalPlan::Graph`).
        ReplicatedWrite::EdgePut { .. }
        | ReplicatedWrite::EdgeDelete { .. }
        | ReplicatedWrite::SetNodeLabels { .. }
        | ReplicatedWrite::RemoveNodeLabels { .. }
        | ReplicatedWrite::EdgePutBatch { .. }
        | ReplicatedWrite::EdgeDeleteBatch { .. } => {
            Ok((entry_graph::decode_arm(ctx.database_id, write)?, None))
        }
        // KV family: a TTL-bearing write carries `resolved_now_ms`.
        ReplicatedWrite::KvTruncate { .. }
        | ReplicatedWrite::KvPut { .. }
        | ReplicatedWrite::KvDelete { .. }
        | ReplicatedWrite::KvInsert { .. }
        | ReplicatedWrite::KvInsertOnConflictUpdate { .. }
        | ReplicatedWrite::KvBatchPut { .. }
        | ReplicatedWrite::KvBatchPutEntryTtls { .. }
        | ReplicatedWrite::KvExpire { .. }
        | ReplicatedWrite::KvPersist { .. }
        | ReplicatedWrite::KvIncr { .. }
        | ReplicatedWrite::KvIncrFloat { .. }
        | ReplicatedWrite::KvCas { .. }
        | ReplicatedWrite::KvGetSet { .. }
        | ReplicatedWrite::KvRegisterSortedIndex { .. }
        | ReplicatedWrite::KvDropSortedIndex { .. }
        | ReplicatedWrite::KvRegisterIndex { .. }
        | ReplicatedWrite::KvDropIndex { .. }
        | ReplicatedWrite::KvFieldSet { .. }
        | ReplicatedWrite::KvTransfer { .. }
        | ReplicatedWrite::KvTransferItem { .. }
        | ReplicatedWrite::KvResolvedWrite { .. } => entry_kv::decode_arm(ctx, write),
        // A timeseries ingest carries the proposer's instant for its untimed
        // rows, installed on every replica as `resolved_now_ms`.
        ReplicatedWrite::TimeseriesIngest {
            default_timestamp_ms,
            ..
        } => Ok((
            entry_columnar_family::decode_arm(ctx, write)?,
            u64::try_from(*default_timestamp_ms).ok(),
        )),
        // Columnar-storage family + overlay sync engines.
        ReplicatedWrite::ColumnarIngest { .. }
        | ReplicatedWrite::FtsIndex { .. }
        | ReplicatedWrite::FtsDelete { .. }
        | ReplicatedWrite::SpatialInsert { .. }
        | ReplicatedWrite::SpatialDelete { .. }
        | ReplicatedWrite::ColumnarBulkDml { .. }
        | ReplicatedWrite::ColumnarBulkDmlResolved { .. }
        | ReplicatedWrite::ColumnarBulkDmlResolvedChecked { .. }
        | ReplicatedWrite::ColumnarTruncate { .. }
        | ReplicatedWrite::TimeseriesTruncate { .. }
        | ReplicatedWrite::TimeseriesAggregateRefresh { .. } => {
            Ok((entry_columnar_family::decode_arm(ctx, write)?, None))
        }
        // Raft-native array cell writes — the cluster SQL DML array path.
        // Distinct from the Lite-sync `ArrayOp` CRDT variant, intercepted below.
        ReplicatedWrite::ArrayCellPut { .. } | ReplicatedWrite::ArrayCellDelete { .. } => {
            Ok((entry_array::decode_arm(ctx, write)?, None))
        }
        // A refused sync frame: every replica's core consumes its sequence.
        ReplicatedWrite::SyncRefuse {
            collection,
            provenance,
            violation,
        } => Ok((
            PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::SyncRefuse {
                collection: nodedb_types::QualifiedCollection::from_stored(
                    ctx.database_id,
                    collection.clone(),
                )?,
                provenance: provenance.clone(),
                violation: violation.clone(),
            }),
            None,
        )),
        // Intercepted upstream, never dispatched here; these arms exist only for exhaustiveness.
        ReplicatedWrite::ArrayOp { .. } => Err(crate::Error::Internal {
            detail: "ArrayOp reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::ArraySchema { .. } => Err(crate::Error::Internal {
            detail: "ArraySchema reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::CutBarrier { .. } => Err(crate::Error::Internal {
            detail: "CutBarrier reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::MirrorSeal { .. } => Err(crate::Error::Internal {
            detail: "MirrorSeal reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::CalvinReadResult { .. } => Err(crate::Error::Internal {
            detail: "CalvinReadResult reached to_physical_plan (should have been intercepted)"
                .into(),
        }),
        ReplicatedWrite::CalvinReadTimeout { .. } => Err(crate::Error::Internal {
            detail: "CalvinReadTimeout reached to_physical_plan (should have been intercepted)"
                .into(),
        }),
        ReplicatedWrite::CalvinFrozenReply { .. } => Err(crate::Error::Internal {
            detail: "CalvinFrozenReply reached to_physical_plan (should have been intercepted)"
                .into(),
        }),
        ReplicatedWrite::CalvinSequenceEffects { .. } => Err(crate::Error::Internal {
            detail: "CalvinSequenceEffects reached to_physical_plan (should have been intercepted)"
                .into(),
        }),
        // The apply loop applies these through `transaction_redo`, which stamps
        // the redo with the entry's Raft coordinates.
        ReplicatedWrite::TransactionRedo { .. } => Err(crate::Error::Internal {
            detail: "TransactionRedo reached to_physical_plan (should have been intercepted)"
                .into(),
        }),
        // The apply loop appends a topic message itself; it reaches no core.
        ReplicatedWrite::TopicPublish { .. } => Err(crate::Error::Internal {
            detail: "TopicPublish reached to_physical_plan (should have been intercepted)".into(),
        }),
        // The apply loop binds the keys in the catalog; it reaches no core.
        ReplicatedWrite::SurrogateBind { .. } => Err(crate::Error::Internal {
            detail: "SurrogateBind reached to_physical_plan (should have been intercepted)".into(),
        }),
        // The apply loop holds a redo stream's chunks itself; they reach no core.
        ReplicatedWrite::RedoChunk { .. } => Err(crate::Error::Internal {
            detail: "RedoChunk reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::RedoAbandon { .. } => Err(crate::Error::Internal {
            detail: "RedoAbandon reached to_physical_plan (should have been intercepted)".into(),
        }),
        // The apply loop runs these itself: each needs a WAL barrier around
        // its core work.
        ReplicatedWrite::TenantPurge { .. } => Err(crate::Error::Internal {
            detail: "TenantPurge reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::CollectionConvert { .. } => Err(crate::Error::Internal {
            detail: "CollectionConvert reached to_physical_plan (should have been intercepted)"
                .into(),
        }),
        ReplicatedWrite::RetentionDrop { .. } => Err(crate::Error::Internal {
            detail: "RetentionDrop reached to_physical_plan (should have been intercepted)".into(),
        }),
        ReplicatedWrite::TimeseriesAggregateImage { .. } => Err(crate::Error::Internal {
            detail: "TimeseriesAggregateImage reached to_physical_plan (should have been \
                intercepted)"
                .into(),
        }),
    }
}
