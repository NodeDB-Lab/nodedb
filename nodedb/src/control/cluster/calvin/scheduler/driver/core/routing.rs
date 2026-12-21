// SPDX-License-Identifier: BUSL-1.1

//! Exhaustive, compile-enforced routing oracle: `PhysicalPlan` → `PlanRouting`.
//!
//! The chokepoint the Calvin scheduler uses to decide whether a plan carried
//! in a `SequencedTxn` participates in this node's vshard. Exhaustive over
//! every `PhysicalPlan` and nested op variant — a new one is a compile error,
//! never a silent gap. Mirrors `required_permission`'s technique.

#![deny(clippy::wildcard_enum_match_arm)]

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{
    ArrayOp, ColumnarOp, CrdtOp, DocumentOp, GraphOp, KvOp, MetaOp, PhysicalPlan, TimeseriesOp,
    VectorOp,
};

use crate::types::{DatabaseId, RecordHomes, VShardId};
use nodedb_types::{CollectionKey, QualifiedCollection};

/// Where a `PhysicalPlan` routes for Calvin cross-shard scheduling purposes.
///
/// `Vshards` carries 1 (collection-homed) or 2 (dual-homed graph edge /
/// cross-collection) participants. `Unroutable` is a KNOWN, named gap — never
/// a silent empty vec — so a caller can log/abort with the precise reason
/// instead of a generic "non-routable" message.
pub(crate) enum PlanRouting {
    /// Collection- or key-homed write: participates in exactly these vshards.
    Vshards(Vec<VShardId>),
    /// This plan must never reach the Data Plane (handled entirely on the
    /// Control Plane, e.g. cluster-fanned-out array ops).
    ControlPlaneOnly,
    /// A read or DDL op that `is_write_plan` already excludes upstream. The
    /// arm exists purely for match exhaustiveness; seeing it inside a
    /// Calvin-scheduled write txn is itself a bug.
    NotAWrite,
    /// A write whose vshard cannot be determined from the plan alone. Named
    /// so the caller's error states WHY, not only that routing failed.
    Unroutable(&'static str),
}

/// Whether any read in `reads` homes to `vshard_id`. A read entry carries the
/// plan's database-qualified name. An entry that does not de-qualify homes
/// nowhere, so a txn whose only work is such a read fails loudly as one that
/// homes no local work.
pub(crate) fn homes_versioned_read(
    reads: &nodedb_types::calvin::VersionedReadSet,
    database_id: DatabaseId,
    vshard_id: u32,
) -> bool {
    reads
        .iter()
        .any(|entry| versioned_read_homes_on(entry, database_id, vshard_id))
}

/// Whether `vshard_id` validates `entry`: its `home_vshard` when set, else
/// its collection's vShard.
pub(crate) fn versioned_read_homes_on(
    entry: &nodedb_types::calvin::VersionedReadEntry,
    database_id: DatabaseId,
    vshard_id: u32,
) -> bool {
    match entry.home_vshard {
        Some(home) => home == vshard_id,
        None => CollectionKey::from_qualified_str(database_id, &entry.collection)
            .is_ok_and(|key| key.vshard().as_u32() == vshard_id),
    }
}

/// Route a collection-homed write to the vShard of its canonical key. The
/// plan carries the database-qualified name, de-qualified here.
fn collection_routing(database_id: DatabaseId, collection: &QualifiedCollection) -> PlanRouting {
    match CollectionKey::from_qualified(database_id, collection) {
        Ok(key) => PlanRouting::Vshards(vec![key.vshard()]),
        Err(_) => PlanRouting::Unroutable(
            "collection name lacks the qualifier of the transaction's database",
        ),
    }
}

#[cfg(test)]
fn collection_vshard(collection: &str) -> VShardId {
    CollectionKey::from_bare(DatabaseId::DEFAULT, collection).vshard()
}

/// Returns the routing decision for `plan`. Exhaustive over every
/// `PhysicalPlan` variant and every op nested inside it — adding a new
/// variant anywhere in this tree is a compile error, never a silent gap.
pub(crate) fn plan_vshard(plan: &PhysicalPlan) -> PlanRouting {
    plan_vshard_in_database(plan, DatabaseId::DEFAULT)
}

pub(crate) fn plan_vshard_in_database(plan: &PhysicalPlan, database_id: DatabaseId) -> PlanRouting {
    match plan {
        PhysicalPlan::Document(op) => document_routing(op, database_id),
        PhysicalPlan::Kv(op) => kv_routing(op, database_id),
        PhysicalPlan::Vector(op) => vector_routing(op, database_id),
        PhysicalPlan::Graph(op) => graph_routing(op),
        PhysicalPlan::Timeseries(op) => timeseries_routing(op, database_id),
        PhysicalPlan::Columnar(op) => columnar_routing(op, database_id),
        PhysicalPlan::Crdt(op) => crdt_routing(op, database_id),
        PhysicalPlan::Array(op) => array_routing(op),
        // Cluster-fanned-out array ops are handled entirely by the
        // Control-Plane `ArrayCoordinator` and never dispatched to the Data
        // Plane (see `data/executor/dispatch/visitor.rs`'s `unreachable!`).
        PhysicalPlan::ClusterArray(_) | PhysicalPlan::ClusterEvent(_) => {
            PlanRouting::ControlPlaneOnly
        }
        // Reads / query operators / metadata ops: `is_write_plan` already
        // excludes every variant of these four families upstream, except a
        // RESTORE batch.
        PhysicalPlan::Text(_) => PlanRouting::NotAWrite,
        PhysicalPlan::Spatial(_) => PlanRouting::NotAWrite,
        PhysicalPlan::Query(_) => PlanRouting::NotAWrite,
        // A RESTORE batch runs on the vShard it names.
        PhysicalPlan::Meta(MetaOp::RestoreRedo(batch)) => {
            PlanRouting::Vshards(vec![VShardId::new(batch.vshard)])
        }
        PhysicalPlan::Meta(_) => PlanRouting::NotAWrite,
    }
}

fn document_routing(op: &DocumentOp, database_id: DatabaseId) -> PlanRouting {
    match op {
        DocumentOp::PointPut { collection, .. }
        | DocumentOp::PointInsert { collection, .. }
        | DocumentOp::PointDelete { collection, .. }
        | DocumentOp::PointUpdate { collection, .. }
        | DocumentOp::BatchInsert { collection, .. }
        | DocumentOp::Upsert { collection, .. }
        | DocumentOp::BatchUpsert { collection, .. }
        | DocumentOp::BulkUpdate { collection, .. }
        | DocumentOp::BulkDelete { collection, .. }
        | DocumentOp::Truncate { collection, .. }
        // The balance write is homed on the TARGET collection it names, which
        // is the whole point of it being a task of its own: the source write it
        // was derived from homes elsewhere, and the pair is dual-homed by the
        // two tasks' own vshards rather than by one plan claiming both.
        | DocumentOp::ApplyBalanceDelta { collection, .. } => {
            collection_routing(database_id, collection)
        }
        // Never scheduled: the write-resolve orchestrator proposes it through
        // Raft directly, on the vshard of the collection it resolved.
        DocumentOp::ResolvedWrite { .. } => PlanRouting::Unroutable(
            "resolved governed write: proposed directly by the write-resolve orchestrator",
        ),
        DocumentOp::InsertSelect {
            target_collection, ..
        } => collection_routing(database_id, target_collection),
        // Both join the target with a DIFFERENT source collection; nothing on
        // the plan enforces the two live on the same vshard.
        DocumentOp::Merge { .. } | DocumentOp::UpdateFromJoin { .. } => PlanRouting::Unroutable(
            "cross-collection write: source/target co-location is not enforced",
        ),
        // Read-only: it reports what the wrapped write will do and mutates
        // nothing.
        DocumentOp::ResolveWrite(_)
        | DocumentOp::PointGet { .. }
        | DocumentOp::Scan { .. }
        | DocumentOp::RangeScan { .. }
        | DocumentOp::IndexLookup { .. }
        | DocumentOp::IndexedFetch { .. }
        | DocumentOp::EstimateCount { .. }
        | DocumentOp::MaterializeScan { .. }
        | DocumentOp::Register { .. } | DocumentOp::RegisterBatch(_) => PlanRouting::NotAWrite,
        // Index DDL, as for the KV index ops: autocommit-only, proposed
        // through the collection's data group, never scheduled.
        DocumentOp::DropIndex { .. } | DocumentOp::BackfillIndex { .. } => PlanRouting::NotAWrite,
    }
}

fn kv_routing(op: &KvOp, database_id: DatabaseId) -> PlanRouting {
    match op {
        KvOp::Put { collection, .. }
        | KvOp::Insert { collection, .. }
        | KvOp::InsertIfAbsent { collection, .. }
        | KvOp::InsertOnConflictUpdate { collection, .. }
        | KvOp::Delete { collection, .. }
        | KvOp::BatchPut { collection, .. }
        | KvOp::Expire { collection, .. }
        | KvOp::Persist { collection, .. }
        | KvOp::FieldSet { collection, .. }
        | KvOp::Truncate { collection, .. }
        | KvOp::Incr { collection, .. }
        | KvOp::IncrFloat { collection, .. }
        | KvOp::Cas { collection, .. }
        | KvOp::GetSet { collection, .. }
        // Transfer moves value between two KEYS in the SAME collection field,
        // so it stays single-home unlike `TransferItem` below.
        | KvOp::Transfer { collection, .. }
        // Predicate DML touches only the collection it names, so it homes on
        // that collection's vshard like every other single-collection write.
        | KvOp::PredicateUpdate { collection, .. }
        | KvOp::PredicateDelete { collection, .. } => {
            collection_routing(database_id, collection)
        }
        // Source and dest are DIFFERENT collections; no co-location guarantee.
        KvOp::TransferItem { .. } => PlanRouting::Unroutable(
            "cross-collection write: source/target co-location is not enforced",
        ),
        // A resolved write carries per-mutation collections and can span two
        // (a resolved `TransferItem`), so the plan alone does not name one
        // home — same gap as `TransferItem` above.
        KvOp::ResolvedWrite { .. } => PlanRouting::Unroutable(
            "resolved KV write: mutations may span collections with no co-location guarantee",
        ),
        // Read-only: it reports what a write will do and mutates nothing.
        KvOp::ResolveWrite(_)
        | KvOp::Get { .. }
        | KvOp::Scan { .. }
        | KvOp::GetTtl { .. }
        | KvOp::BatchGet { .. }
        | KvOp::FieldGet { .. }
        | KvOp::MaterializeScan { .. }
        | KvOp::RegisterIndex { .. }
        | KvOp::DropIndex { .. }
        | KvOp::RegisterSortedIndex { .. }
        | KvOp::DropSortedIndex { .. }
        | KvOp::SortedIndexRank { .. }
        | KvOp::SortedIndexTopK { .. }
        | KvOp::SortedIndexRange { .. }
        | KvOp::SortedIndexCount { .. }
        | KvOp::SortedIndexScore { .. }
        | KvOp::SortedIndexTxnRead { .. } => PlanRouting::NotAWrite,
    }
}

fn vector_routing(op: &VectorOp, database_id: DatabaseId) -> PlanRouting {
    match op {
        VectorOp::Insert { collection, .. }
        | VectorOp::BatchInsert { collection, .. }
        | VectorOp::Delete { collection, .. }
        | VectorOp::DeleteBySurrogate { collection, .. }
        | VectorOp::SparseInsert { collection, .. }
        | VectorOp::SparseDelete { collection, .. }
        | VectorOp::MultiVectorInsert { collection, .. }
        | VectorOp::MultiVectorDelete { collection, .. }
        | VectorOp::DirectUpsert { collection, .. }
        | VectorOp::DirectInsert { collection, .. }
        | VectorOp::DirectInsertIfAbsent { collection, .. }
        | VectorOp::DirectBatchWrite { collection, .. }
        | VectorOp::DirectDelete { collection, .. }
        | VectorOp::DirectTruncate { collection, .. }
        | VectorOp::DirectUpdate { collection, .. } => collection_routing(database_id, collection),
        // Never scheduled: the write-resolve orchestrator proposes it through
        // Raft directly, on the vshard of the collection it resolved.
        VectorOp::ResolvedDirectWrite { .. } => PlanRouting::Unroutable(
            "resolved governed vector write: proposed directly by the write-resolve orchestrator",
        ),
        // Read-only: it reports what the wrapped write will do and mutates
        // nothing.
        VectorOp::ResolveDirectWrite(_)
        | VectorOp::Search { .. }
        | VectorOp::MultiSearch { .. }
        | VectorOp::SetParams { .. }
        | VectorOp::DropIndex { .. }
        | VectorOp::QueryStats { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. }
        | VectorOp::SparseSearch { .. }
        | VectorOp::MultiVectorScoreSearch { .. } => PlanRouting::NotAWrite,
    }
}

fn graph_routing(op: &GraphOp) -> PlanRouting {
    match op {
        // Edge plans are key-homed (dual-homed across endpoints), not
        // collection-homed: route to from_key(src) ∪ from_key(dst).
        GraphOp::EdgePut { src_id, dst_id, .. } | GraphOp::EdgeDelete { src_id, dst_id, .. } => {
            PlanRouting::Vshards(RecordHomes::edge(src_id, dst_id).iter().collect())
        }
        // A batch is the union of its edges' homes, under the same key-homing
        // rule as the single-edge plans above.
        GraphOp::EdgePutBatch { edges } | GraphOp::EdgeDeleteBatch { edges } => {
            // First-seen order, deduplicated through an ordered seen-set.
            let mut vshards: Vec<VShardId> = Vec::new();
            let mut seen: BTreeSet<u32> = BTreeSet::new();
            for edge in edges {
                for vshard in RecordHomes::edge(&edge.src_id, &edge.dst_id).iter() {
                    if seen.insert(vshard.as_u32()) {
                        vshards.push(vshard);
                    }
                }
            }
            if vshards.is_empty() {
                // An empty batch touches nothing; it is a no-op write, not a
                // routing gap. Naming it keeps the empty vec from ever again
                // meaning "unrecognized variant".
                PlanRouting::Unroutable("edge batch carries no edges")
            } else {
                PlanRouting::Vshards(vshards)
            }
        }
        // Node-label writes are key-homed on `node_id`, the same mechanism the
        // edge plans use for their endpoints.
        // A node delete's guard runs on the node's key home, which holds
        // every edge incident on the node.
        GraphOp::SetNodeLabels { node_id, .. }
        | GraphOp::RemoveNodeLabels { node_id, .. }
        | GraphOp::NodeEdgeGuard { node_id, .. } => {
            PlanRouting::Vshards(vec![VShardId::from_key(node_id.as_bytes())])
        }
        // A TRUNCATE's edge share and a CRDT delete's presence guard run on
        // the vShard they name.
        GraphOp::TruncateEdges { vshard, .. } | GraphOp::NodePresenceGuard { vshard, .. } => {
            PlanRouting::Vshards(vec![VShardId::new(*vshard)])
        }
        // Read-only: it decides the wrapped delete's policy and mutates nothing.
        GraphOp::ResolveEdgeDelete(_)
        | GraphOp::Hop { .. }
        | GraphOp::Neighbors { .. }
        | GraphOp::NeighborsMulti { .. }
        | GraphOp::Path { .. }
        | GraphOp::Subgraph { .. }
        | GraphOp::RagFusion { .. }
        | GraphOp::Algo { .. }
        | GraphOp::Match { .. }
        | GraphOp::MatchContinuation { .. }
        | GraphOp::MatchVarLenResume { .. }
        | GraphOp::BspSuperstep(_)
        | GraphOp::WccSuperstep(_)
        | GraphOp::TemporalNeighbors { .. }
        | GraphOp::Stats { .. }
        | GraphOp::NodePresenceRead { .. } => PlanRouting::NotAWrite,
    }
}

fn timeseries_routing(op: &TimeseriesOp, database_id: DatabaseId) -> PlanRouting {
    match op {
        TimeseriesOp::Ingest { collection, .. }
        | TimeseriesOp::Truncate { collection, .. }
        | TimeseriesOp::RefreshAggregate { collection, .. } => {
            collection_routing(database_id, collection)
        }
        // Read-only: it reports the lines the wrapped ingest will store and
        // mutates nothing. Partition maintenance changes no row.
        TimeseriesOp::ResolveIngest(_)
        | TimeseriesOp::Scan { .. }
        | TimeseriesOp::Partitions { .. }
        | TimeseriesOp::ReadAggregate { .. } => PlanRouting::NotAWrite,
    }
}

fn columnar_routing(op: &ColumnarOp, database_id: DatabaseId) -> PlanRouting {
    match op {
        ColumnarOp::Insert { collection, .. }
        | ColumnarOp::Update { collection, .. }
        | ColumnarOp::Delete { collection, .. }
        | ColumnarOp::ResolvedUpdate { collection, .. }
        | ColumnarOp::ResolvedDelete { collection, .. }
        | ColumnarOp::Truncate { collection, .. } => collection_routing(database_id, collection),
        ColumnarOp::Scan { .. }
        | ColumnarOp::MaterializeScan { .. }
        | ColumnarOp::ResolveDml { .. } => PlanRouting::NotAWrite,
    }
}

fn crdt_routing(op: &CrdtOp, database_id: DatabaseId) -> PlanRouting {
    match op {
        CrdtOp::Apply { collection, .. }
        | CrdtOp::ApplyAuthenticated { collection, .. }
        | CrdtOp::ListInsert { collection, .. }
        | CrdtOp::ListDelete { collection, .. }
        | CrdtOp::ListMove { collection, .. }
        | CrdtOp::DocUpsert { collection, .. }
        | CrdtOp::DocDelete { collection, .. }
        | CrdtOp::DocDeleteMany { collection, .. }
        | CrdtOp::DocTruncate { collection, .. }
        | CrdtOp::SetConstraints { collection, .. }
        | CrdtOp::DropConstraints { collection, .. }
        | CrdtOp::RestoreToVersion { collection, .. }
        | CrdtOp::ImportSnapshot { collection, .. } => collection_routing(database_id, collection),
        CrdtOp::Read { .. }
        | CrdtOp::PreviewApply { .. }
        | CrdtOp::BuildMergeDelta { .. }
        | CrdtOp::ReadConstraints { .. }
        | CrdtOp::GetPolicy { .. }
        | CrdtOp::ReadAtVersion { .. }
        | CrdtOp::GetVersionVector { .. }
        | CrdtOp::ExportDelta { .. }
        | CrdtOp::SetPolicy { .. }
        | CrdtOp::CompactAtVersion { .. } => PlanRouting::NotAWrite,
    }
}

fn array_routing(op: &ArrayOp) -> PlanRouting {
    match op {
        // A cell write names the vShard its cells' tiles live on.
        ArrayOp::Put { vshard_id, .. } | ArrayOp::Delete { vshard_id, .. } => {
            PlanRouting::Vshards(vec![VShardId::new(*vshard_id)])
        }
        // A flush writes every tile of the array on a node, and a
        // transaction never stages one.
        ArrayOp::Flush { .. } => PlanRouting::Unroutable(
            "an array flush writes every tile of the array on a node, and runs outside a \
             transaction",
        ),
        ArrayOp::OpenArray { .. }
        | ArrayOp::Compact { .. }
        | ArrayOp::DropArray { .. }
        | ArrayOp::RekeyArray { .. }
        | ArrayOp::PurgeArrayDrop { .. }
        | ArrayOp::Slice { .. }
        | ArrayOp::Aggregate { .. }
        | ArrayOp::Elementwise { .. }
        | ArrayOp::SurrogateBitmapScan { .. } => PlanRouting::NotAWrite,
    }
}

#[cfg(test)]
#[path = "routing_tests.rs"]
mod tests;
