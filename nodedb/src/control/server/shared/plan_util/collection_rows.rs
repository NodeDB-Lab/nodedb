// SPDX-License-Identifier: BUSL-1.1

//! The collection an engine operation reads or writes rows of.
//!
//! Each function matches its operation family variant by variant. A variant
//! that reads or writes rows of one named collection reports it.

use nodedb_physical::physical_plan::{
    ColumnarOp, DocumentOp, GraphOp, SpatialOp, TextOp, TimeseriesOp, VectorOp,
};

pub(super) fn document_collection(op: &DocumentOp) -> Option<&str> {
    match op {
        DocumentOp::PointGet { collection, .. }
        | DocumentOp::PointPut { collection, .. }
        | DocumentOp::PointInsert { collection, .. }
        | DocumentOp::PointDelete { collection, .. }
        | DocumentOp::PointUpdate { collection, .. }
        | DocumentOp::Scan { collection, .. }
        | DocumentOp::BatchInsert { collection, .. }
        | DocumentOp::RangeScan { collection, .. }
        | DocumentOp::Register { collection, .. }
        | DocumentOp::IndexLookup { collection, .. }
        | DocumentOp::IndexedFetch { collection, .. }
        | DocumentOp::DropIndex { collection, .. }
        | DocumentOp::BackfillIndex { collection, .. }
        | DocumentOp::Truncate { collection, .. }
        | DocumentOp::EstimateCount { collection, .. }
        | DocumentOp::Upsert { collection, .. }
        | DocumentOp::BatchUpsert { collection, .. }
        | DocumentOp::BulkUpdate { collection, .. }
        | DocumentOp::BulkDelete { collection, .. }
        | DocumentOp::MaterializeScan { collection, .. }
        | DocumentOp::ApplyBalanceDelta { collection, .. } => Some(collection.as_str()),
        // The source is read, but every written or RETURNING row belongs to
        // the target: that is the collection whose policies and write
        // version apply.
        DocumentOp::InsertSelect {
            target_collection, ..
        }
        | DocumentOp::Merge {
            target_collection, ..
        }
        | DocumentOp::UpdateFromJoin {
            target_collection, ..
        } => Some(target_collection.as_str()),
        // The wrapped op is the intercepted write verbatim.
        DocumentOp::ResolveWrite(inner) => document_collection(inner),
        DocumentOp::RegisterBatch(specs) => specs.first().map(|s| s.collection.as_str()),
        // The mutations can span collections. `metered_collections` names
        // each one.
        DocumentOp::ResolvedWrite { .. } => None,
    }
}

pub(super) fn vector_collection(op: &VectorOp) -> Option<&str> {
    match op {
        VectorOp::Search { collection, .. }
        | VectorOp::Insert { collection, .. }
        | VectorOp::BatchInsert { collection, .. }
        | VectorOp::MultiSearch { collection, .. }
        | VectorOp::Delete { collection, .. }
        | VectorOp::DeleteBySurrogate { collection, .. }
        | VectorOp::SetParams { collection, .. }
        | VectorOp::QueryStats { collection, .. }
        | VectorOp::SparseInsert { collection, .. }
        | VectorOp::SparseSearch { collection, .. }
        | VectorOp::SparseDelete { collection, .. }
        | VectorOp::MultiVectorInsert { collection, .. }
        | VectorOp::MultiVectorDelete { collection, .. }
        | VectorOp::MultiVectorScoreSearch { collection, .. }
        // A vector-primary collection stores its row here and nowhere else,
        // so these ops are the only source a policy can key on.
        | VectorOp::DirectUpsert { collection, .. }
        | VectorOp::DirectInsert { collection, .. }
        | VectorOp::DirectInsertIfAbsent { collection, .. }
        | VectorOp::DirectBatchWrite { collection, .. }
        | VectorOp::DirectDelete { collection, .. }
        | VectorOp::DirectTruncate { collection, .. }
        | VectorOp::DirectUpdate { collection, .. }
        | VectorOp::ResolvedDirectWrite { collection, .. } => Some(collection.as_str()),
        // The wrapped op is the intercepted write verbatim.
        VectorOp::ResolveDirectWrite(inner) => vector_collection(inner),
        // Index maintenance: it reorganizes the index and reads or writes
        // no row.
        VectorOp::DropIndex { .. }
        | VectorOp::Seal { .. }
        | VectorOp::CompactIndex { .. }
        | VectorOp::Rebuild { .. } => None,
    }
}

pub(super) fn graph_collection(op: &GraphOp) -> Option<&str> {
    match op {
        GraphOp::EdgePut { collection, .. }
        | GraphOp::EdgeDelete { collection, .. }
        | GraphOp::RagFusion { collection, .. }
        | GraphOp::TemporalNeighbors { collection, .. }
        | GraphOp::NodeEdgeGuard { collection, .. }
        | GraphOp::NodePresenceGuard { collection, .. }
        | GraphOp::TruncateEdges { collection, .. }
        | GraphOp::NodePresenceRead { collection, .. } => Some(collection.as_str()),
        // A traversal scoped to a collection reads its edges. An unscoped
        // traversal names none.
        GraphOp::Hop { collection, .. }
        | GraphOp::Neighbors { collection, .. }
        | GraphOp::NeighborsMulti { collection, .. }
        | GraphOp::Path { collection, .. }
        | GraphOp::Subgraph { collection, .. }
        | GraphOp::Stats { collection, .. } => collection.as_ref().map(|c| c.as_str()),
        // The wrapped op is the intercepted delete verbatim.
        GraphOp::ResolveEdgeDelete(inner) => graph_collection(inner),
        // Each edge names its own collection, so a batch can span several.
        // `metered_collections` names each one.
        GraphOp::EdgePutBatch { .. } | GraphOp::EdgeDeleteBatch { .. } => None,
        // `params.collection` is a bare catalog name, not a qualified
        // collection. The algorithm dispatch gates its read before it runs.
        GraphOp::Algo { .. } | GraphOp::BspSuperstep(_) | GraphOp::WccSuperstep(_) => None,
        // A pattern names its collections inside the encoded query.
        GraphOp::Match { .. }
        | GraphOp::MatchContinuation { .. }
        | GraphOp::MatchVarLenResume { .. } => None,
        // A label change names a node and no collection.
        GraphOp::SetNodeLabels { .. } | GraphOp::RemoveNodeLabels { .. } => None,
    }
}

pub(super) fn text_collection(op: &TextOp) -> Option<&str> {
    match op {
        TextOp::Search { collection, .. }
        | TextOp::BM25ScoreScan { collection, .. }
        | TextOp::PhraseSearch { collection, .. }
        | TextOp::HybridSearch { collection, .. }
        | TextOp::FtsIndexDoc { collection, .. }
        | TextOp::FtsDeleteDoc { collection, .. }
        | TextOp::HybridSearchTriple { collection, .. }
        | TextOp::SetTextConfig { collection, .. }
        | TextOp::RebuildIndex { collection, .. } => Some(collection.as_str()),
    }
}

pub(super) fn columnar_collection(op: &ColumnarOp) -> Option<&str> {
    match op {
        ColumnarOp::Scan { collection, .. }
        | ColumnarOp::Insert { collection, .. }
        | ColumnarOp::Update { collection, .. }
        | ColumnarOp::Delete { collection, .. }
        | ColumnarOp::ResolvedUpdate { collection, .. }
        | ColumnarOp::ResolvedDelete { collection, .. }
        | ColumnarOp::ResolveDml { collection, .. }
        | ColumnarOp::MaterializeScan { collection, .. }
        | ColumnarOp::Truncate { collection, .. } => Some(collection.as_str()),
    }
}

pub(super) fn timeseries_collection(op: &TimeseriesOp) -> Option<&str> {
    match op {
        TimeseriesOp::Scan { collection, .. }
        | TimeseriesOp::Ingest { collection, .. }
        | TimeseriesOp::Truncate { collection, .. }
        | TimeseriesOp::RefreshAggregate { collection, .. }
        | TimeseriesOp::Partitions { collection, .. }
        | TimeseriesOp::ReadAggregate { collection, .. } => Some(collection.as_str()),
        // Read-only resolve wrapper: it reports the wrapped ingest's
        // collection.
        TimeseriesOp::ResolveIngest(inner) => timeseries_collection(&inner.ingest),
    }
}

pub(super) fn spatial_collection(op: &SpatialOp) -> Option<&str> {
    match op {
        SpatialOp::Insert { collection, .. }
        | SpatialOp::Delete { collection, .. }
        | SpatialOp::Scan { collection, .. } => Some(collection.as_str()),
    }
}

#[cfg(test)]
#[path = "collection_rows_tests.rs"]
mod tests;
