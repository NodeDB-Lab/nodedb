// SPDX-License-Identifier: BUSL-1.1

//! Footprints of vector, text, columnar, timeseries and spatial ops.
//!
//! Each write keys its collection. A sync frame, a write with sync
//! provenance, also keys the high-water mark of its stream.

use nodedb_physical::physical_plan::{ColumnarOp, SpatialOp, TextOp, TimeseriesOp, VectorOp};
use nodedb_types::QualifiedCollection;
use nodedb_types::sync::wire::SyncProvenance;

use super::class::{Footprint, Scope};
use super::keys::{KeySet, read_of, write_of};
use super::plan::plan_footprint;

/// A write of `collection`, and of the stream mark a sync frame advances.
fn sync_write(
    collection: &QualifiedCollection,
    provenance: &Option<SyncProvenance>,
    scope: &Scope,
) -> Footprint {
    KeySet::new(scope)
        .collection(collection)
        .sync(provenance.as_ref())
        .write()
}

pub(super) fn vector_footprint(op: &VectorOp, scope: &Scope) -> Footprint {
    match op {
        // An inline prefilter plan runs on this core as part of the search.
        VectorOp::Search {
            collection,
            inline_prefilter_plan,
            ..
        } => match inline_prefilter_plan {
            Some(prefilter) => read_of(collection, scope).join(plan_footprint(prefilter, scope)),
            None => read_of(collection, scope),
        },
        VectorOp::MultiSearch { collection, .. }
        | VectorOp::SparseSearch { collection, .. }
        | VectorOp::MultiVectorScoreSearch { collection, .. }
        | VectorOp::QueryStats { collection, .. } => read_of(collection, scope),
        VectorOp::Insert {
            collection,
            provenance,
            ..
        }
        | VectorOp::DeleteBySurrogate {
            collection,
            provenance,
            ..
        } => sync_write(collection, provenance, scope),
        VectorOp::BatchInsert { collection, .. }
        | VectorOp::Delete { collection, .. }
        | VectorOp::SetParams { collection, .. }
        | VectorOp::DropIndex { collection, .. }
        | VectorOp::Seal { collection, .. }
        | VectorOp::CompactIndex { collection, .. }
        | VectorOp::Rebuild { collection, .. }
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
        | VectorOp::DirectUpdate { collection, .. }
        | VectorOp::ResolvedDirectWrite { collection, .. } => write_of(collection, scope),
        // The resolve pass reads what the wrapped write writes.
        VectorOp::ResolveDirectWrite(inner) => vector_footprint(inner, scope),
    }
}

pub(super) fn text_footprint(op: &TextOp, scope: &Scope) -> Footprint {
    match op {
        TextOp::Search { collection, .. }
        | TextOp::BM25ScoreScan { collection, .. }
        | TextOp::PhraseSearch { collection, .. }
        | TextOp::HybridSearch { collection, .. } => read_of(collection, scope),
        // The triple search also walks the graph.
        TextOp::HybridSearchTriple { collection, .. } => {
            KeySet::new(scope).collection(collection).graph().read()
        }
        TextOp::FtsIndexDoc {
            collection,
            provenance,
            ..
        }
        | TextOp::FtsDeleteDoc {
            collection,
            provenance,
            ..
        } => sync_write(collection, provenance, scope),
        TextOp::SetTextConfig { collection, .. } | TextOp::RebuildIndex { collection, .. } => {
            write_of(collection, scope)
        }
    }
}

pub(super) fn columnar_footprint(op: &ColumnarOp, scope: &Scope) -> Footprint {
    match op {
        ColumnarOp::Scan { collection, .. } | ColumnarOp::MaterializeScan { collection, .. } => {
            read_of(collection, scope)
        }
        ColumnarOp::Insert {
            collection,
            provenance,
            ..
        }
        | ColumnarOp::ResolvedDelete {
            collection,
            provenance,
            ..
        }
        | ColumnarOp::Truncate {
            collection,
            provenance,
            ..
        } => sync_write(collection, provenance, scope),
        ColumnarOp::Update { collection, .. }
        | ColumnarOp::Delete { collection, .. }
        | ColumnarOp::ResolvedUpdate { collection, .. }
        | ColumnarOp::ResolveDml { collection, .. } => write_of(collection, scope),
    }
}

pub(super) fn timeseries_footprint(op: &TimeseriesOp, scope: &Scope) -> Footprint {
    match op {
        TimeseriesOp::Scan { collection, .. } => read_of(collection, scope),
        TimeseriesOp::Ingest {
            collection,
            provenance,
            ..
        } => sync_write(collection, provenance, scope),
        // The resolve pass reads what the wrapped ingest writes.
        TimeseriesOp::ResolveIngest(resolve) => timeseries_footprint(&resolve.ingest, scope),
        // Each aggregate op names its aggregate's root source collection. An
        // aggregate read folds the aggregate's backlog before it answers.
        TimeseriesOp::Truncate { collection, .. }
        | TimeseriesOp::RefreshAggregate { collection, .. }
        | TimeseriesOp::Partitions { collection, .. }
        | TimeseriesOp::ReadAggregate { collection, .. } => write_of(collection, scope),
    }
}

pub(super) fn spatial_footprint(op: &SpatialOp, scope: &Scope) -> Footprint {
    match op {
        SpatialOp::Scan { collection, .. } => read_of(collection, scope),
        SpatialOp::Insert {
            collection,
            provenance,
            ..
        }
        | SpatialOp::Delete {
            collection,
            provenance,
            ..
        } => sync_write(collection, provenance, scope),
    }
}

#[cfg(test)]
#[path = "engines_tests.rs"]
mod tests;
