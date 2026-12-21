// SPDX-License-Identifier: BUSL-1.1

//! A write plan proven safe to put on the Raft wire.
//!
//! A compiled RLS predicate is decided against the writing identity, which a
//! follower lacks, so it can't cross the wire. [`ReplicableWrite`] makes that
//! state unrepresentable instead of refusing it again at each encode site.

use crate::bridge::envelope::PhysicalPlan;

/// A write plan whose RLS write-check slots are all decided (never
/// `PendingInjection`, and `Predicate` only on a record that carries it to
/// every applier). Private field, only the two constructors below build
/// it, so the guarantee holds for every value that exists.
pub struct ReplicableWrite<'a>(&'a PhysicalPlan);

impl<'a> ReplicableWrite<'a> {
    /// Decide `plan` for replication, or refuse it. Control Plane only. An op
    /// with a deferred policy decision must resolve to a concrete row set first;
    /// a slot still at `PendingInjection` is refused as never policy-checked.
    pub fn decide_for_replication(plan: &'a PhysicalPlan) -> crate::Result<Self> {
        let checks = plan.rls_write_checks();
        if checks.iter().any(|c| c.is_pending_injection()) {
            return Err(crate::Error::PlanError {
                detail: format!(
                    "internal invariant break: this write on '{}' reached the Raft propose path \
                     before RLS injection decided its write-policy check \
                     (RlsWriteCheck::PendingInjection); this is a skipped injection step, not a \
                     policy rejection.",
                    plan.collection().unwrap_or("<unknown>")
                ),
            });
        }
        if !record_carries_write_policy(plan) && checks.iter().any(|c| c.has_predicate()) {
            return Err(crate::Error::PlanError {
                detail: format!(
                    "this write on '{}' carries an RLS write policy whose decision is deferred \
                     to the handler, and a follower has no writing identity to evaluate it \
                     against. It must be resolved to a concrete row set before it is proposed.",
                    plan.collection().unwrap_or("<unknown>")
                ),
            });
        }
        // Each replica accepts different lines against its own tag
        // cardinality and memory budget, so a timeseries ingest resolves to
        // its rows on the proposer, and the entry carries those rows.
        if crate::control::write_resolve::is_unresolved_ingest(plan) {
            return Err(crate::Error::Internal {
                detail: format!(
                    "internal invariant break: a timeseries ingest on '{}' reached the Raft \
                     propose path unresolved; the proposer resolves it with \
                     `resolve_for_log` before it builds the entry",
                    plan.collection().unwrap_or("<unknown>")
                ),
            });
        }
        Ok(Self(plan))
    }

    /// Wrap a plan rebuilt from an already-committed entry, without deciding
    /// anything. Sound only for replay/catchup: the caller owes the guarantee
    /// that checks came from the committed entry, not a live identity.
    pub fn for_already_committed_entry(plan: &'a PhysicalPlan) -> Self {
        Self(plan)
    }

    /// The wrapped plan.
    pub fn plan(&self) -> &'a PhysicalPlan {
        self.0
    }
}

/// Whether `plan`'s replicated record carries its compiled write policy.
///
/// A materialized document write (`PointPut`, `PointInsert`, `BatchInsert`)
/// travels with the predicate compiled against the writing identity. Every
/// applier decides it against the row it materializes, so no identity is
/// needed there. The compiled bytes hold literal comparisons only:
/// `substitute_to_scan_filters` binds every `$auth.*` reference and function
/// on the proposer, and the policy language has no clock, random, sequence,
/// or subquery input, so every replica reaches the same verdict. Every other op drops its check on the wire and must resolve
/// before it is proposed. Exhaustive so a new op decides here.
fn record_carries_write_policy(plan: &PhysicalPlan) -> bool {
    use nodedb_physical::physical_plan::{ColumnarOp, DocumentOp, KvOp};
    match plan {
        PhysicalPlan::Document(op) => match op {
            DocumentOp::PointPut { .. }
            | DocumentOp::PointInsert { .. }
            | DocumentOp::BatchInsert { .. } => true,
            DocumentOp::PointGet { .. }
            | DocumentOp::PointUpdate { .. }
            | DocumentOp::PointDelete { .. }
            | DocumentOp::Upsert { .. }
            | DocumentOp::BatchUpsert { .. }
            | DocumentOp::BulkUpdate { .. }
            | DocumentOp::BulkDelete { .. }
            | DocumentOp::Merge { .. }
            | DocumentOp::UpdateFromJoin { .. }
            | DocumentOp::ResolveWrite(_)
            | DocumentOp::ResolvedWrite { .. }
            | DocumentOp::InsertSelect { .. }
            | DocumentOp::Scan { .. }
            | DocumentOp::RangeScan { .. }
            | DocumentOp::Register { .. }
            | DocumentOp::RegisterBatch(_)
            | DocumentOp::IndexLookup { .. }
            | DocumentOp::IndexedFetch { .. }
            | DocumentOp::DropIndex { .. }
            | DocumentOp::BackfillIndex { .. }
            | DocumentOp::Truncate { .. }
            | DocumentOp::EstimateCount { .. }
            | DocumentOp::MaterializeScan { .. }
            | DocumentOp::ApplyBalanceDelta { .. } => false,
        },
        PhysicalPlan::Columnar(op) => match op {
            ColumnarOp::Insert { .. } => true,
            ColumnarOp::Scan { .. }
            | ColumnarOp::Update { .. }
            | ColumnarOp::Delete { .. }
            | ColumnarOp::ResolvedUpdate { .. }
            | ColumnarOp::ResolvedDelete { .. }
            | ColumnarOp::ResolveDml { .. }
            | ColumnarOp::MaterializeScan { .. }
            | ColumnarOp::Truncate { .. } => false,
        },
        PhysicalPlan::Kv(op) => match op {
            KvOp::Put { .. } | KvOp::Insert { .. } => true,
            KvOp::BatchPut { intent, .. } => !intent.depends_on_stored_rows(),
            KvOp::Get { .. }
            | KvOp::InsertIfAbsent { .. }
            | KvOp::InsertOnConflictUpdate { .. }
            | KvOp::Delete { .. }
            | KvOp::Scan { .. }
            | KvOp::Expire { .. }
            | KvOp::Persist { .. }
            | KvOp::GetTtl { .. }
            | KvOp::BatchGet { .. }
            | KvOp::RegisterIndex { .. }
            | KvOp::DropIndex { .. }
            | KvOp::FieldGet { .. }
            | KvOp::FieldSet { .. }
            | KvOp::Truncate { .. }
            | KvOp::Incr { .. }
            | KvOp::IncrFloat { .. }
            | KvOp::Cas { .. }
            | KvOp::GetSet { .. }
            | KvOp::RegisterSortedIndex { .. }
            | KvOp::DropSortedIndex { .. }
            | KvOp::SortedIndexRank { .. }
            | KvOp::SortedIndexTopK { .. }
            | KvOp::SortedIndexRange { .. }
            | KvOp::SortedIndexCount { .. }
            | KvOp::SortedIndexScore { .. }
            | KvOp::SortedIndexTxnRead { .. }
            | KvOp::Transfer { .. }
            | KvOp::TransferItem { .. }
            | KvOp::MaterializeScan { .. }
            | KvOp::PredicateUpdate { .. }
            | KvOp::PredicateDelete { .. }
            | KvOp::ResolveWrite(_)
            | KvOp::ResolvedWrite { .. } => false,
        },
        PhysicalPlan::Vector(_)
        | PhysicalPlan::Graph(_)
        | PhysicalPlan::Text(_)
        | PhysicalPlan::Timeseries(_)
        | PhysicalPlan::Spatial(_)
        | PhysicalPlan::Crdt(_)
        | PhysicalPlan::Query(_)
        | PhysicalPlan::Meta(_)
        | PhysicalPlan::Array(_)
        | PhysicalPlan::ClusterArray(_)
        | PhysicalPlan::ClusterEvent(_) => false,
    }
}

#[cfg(test)]
#[path = "replicable_write_tests.rs"]
mod tests;
