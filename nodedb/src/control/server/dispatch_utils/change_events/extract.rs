// SPDX-License-Identifier: BUSL-1.1

//! Write-metadata extraction for dispatched writes: which rows a physical plan
//! changes, named the way a CDC subscriber addresses them.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::change_stream::ChangeOperation;
use crate::types::TenantId;
use nodedb_physical::physical_plan::{
    ArrayOp, ColumnarOp, CrdtOp, DocumentOp, DocumentResolvedMutation, MetaOp, TimeseriesOp,
    VectorOp, VectorResolvedMutation, VectorWriteTargets,
};
use nodedb_types::{RowIdentity, StorageKey};

use super::cluster_array::cluster_array_change_meta;
use super::redo::redo_change_meta;

/// One row change a plan yields: `(collection, row identity, op)`.
pub(super) type WriteChangeMeta = (String, RowIdentity, ChangeOperation);

/// The identity a batch or predicate write reports: every row in the
/// collection, not one addressable row. A subscriber sees `"*"`.
pub(super) fn every_row() -> RowIdentity {
    RowIdentity::from_user_key("*")
}

/// The name a row change of `array_id` carries. A plan names an array by its
/// bare name and its own database. A change names its collection qualified, as
/// every other plan does.
pub(super) fn array_change_name(array_id: &nodedb_array::types::ArrayId) -> String {
    nodedb_types::QualifiedCollection::new(array_id.database_id, &array_id.name)
        .as_str()
        .to_owned()
}

/// One event per point-targeted vector-primary surrogate; a predicate write
/// names every row, like `BulkUpdate` / `BulkDelete`.
fn vector_target_events(
    collection: &nodedb_types::QualifiedCollection,
    targets: &VectorWriteTargets,
    operation: ChangeOperation,
) -> Vec<WriteChangeMeta> {
    match targets {
        VectorWriteTargets::Surrogates(surrogates) => surrogates
            .iter()
            .map(|s| {
                (
                    collection.to_string(),
                    StorageKey::for_surrogate(*s).to_identity(),
                    operation,
                )
            })
            .collect(),
        VectorWriteTargets::Predicate(_) => {
            vec![(collection.to_string(), every_row(), operation)]
        }
    }
}

/// One event per resolved vector-primary mutation, naming every row touched —
/// never collapsed to "*". An upsert's pre-image is what the resolve found
/// stored: absent is an insert, present is an update.
fn vector_resolved_change_meta(
    collection: &str,
    mutations: &[VectorResolvedMutation],
) -> Vec<WriteChangeMeta> {
    mutations
        .iter()
        .map(|mutation| {
            let operation = match mutation {
                VectorResolvedMutation::Delete { .. } => ChangeOperation::Delete,
                VectorResolvedMutation::Update { .. } => ChangeOperation::Update,
                VectorResolvedMutation::Upsert { old_payload, .. } => match old_payload {
                    Some(_) => ChangeOperation::Update,
                    None => ChangeOperation::Insert,
                },
            };
            (
                collection.to_owned(),
                StorageKey::for_surrogate(mutation.surrogate()).to_identity(),
                operation,
            )
        })
        .collect()
}

/// Extract write metadata from a physical plan for change event publishing.
///
/// One `(collection, identity, op)` tuple per row change; empty for reads/DDL.
/// The identity is the one a CDC subscriber addresses the row by: the
/// user-facing primary key, the KV key bytes, or the decimal surrogate.
/// Exhaustive over [`PhysicalPlan`] — no catch-all — so a new variant is a compile error.
pub(super) fn extract_write_metadata(
    plan: &PhysicalPlan,
    _tenant_id: TenantId,
) -> Vec<WriteChangeMeta> {
    match plan {
        PhysicalPlan::Document(DocumentOp::PointPut {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Insert,
        )],
        PhysicalPlan::Document(DocumentOp::PointDelete {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Delete,
        )],
        PhysicalPlan::Document(DocumentOp::PointUpdate {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Update,
        )],
        // `PointInsert` is plain SQL INSERT; distinct from `PointPut` (unconditional
        // overwrite, used by non-SQL write paths).
        PhysicalPlan::Document(DocumentOp::PointInsert {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Insert,
        )],
        PhysicalPlan::Document(DocumentOp::Upsert {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Insert,
        )],
        // One event per row of the page, reported like a point `Upsert`.
        PhysicalPlan::Document(DocumentOp::BatchUpsert {
            collection,
            documents,
            ..
        }) => documents
            .iter()
            .map(|(document_id, _)| {
                (
                    collection.to_string(),
                    RowIdentity::from_user_key(document_id.clone()),
                    ChangeOperation::Insert,
                )
            })
            .collect(),
        PhysicalPlan::Document(DocumentOp::BatchInsert { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Insert)]
        }
        PhysicalPlan::Document(DocumentOp::InsertSelect {
            target_collection, ..
        }) => vec![(
            target_collection.to_string(),
            every_row(),
            ChangeOperation::Insert,
        )],
        PhysicalPlan::Document(DocumentOp::BulkUpdate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Update)]
        }
        PhysicalPlan::Document(DocumentOp::BulkDelete { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Delete)]
        }
        PhysicalPlan::Document(DocumentOp::Truncate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Delete)]
        }
        PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
            target_collection, ..
        }) => vec![(
            target_collection.to_string(),
            every_row(),
            ChangeOperation::Update,
        )],
        // MERGE mixes INSERT/UPDATE/DELETE per arm; not individually addressable, so
        // reported as one `Update` like `BulkUpdate`.
        PhysicalPlan::Document(DocumentOp::Merge {
            target_collection, ..
        }) => vec![(
            target_collection.to_string(),
            every_row(),
            ChangeOperation::Update,
        )],
        // Reports one event per mutation, naming every row touched — never collapses to "*".
        // Precondition is what the resolve found stored: absent = insert, present = update.
        PhysicalPlan::Document(DocumentOp::ResolvedWrite { mutations, .. }) => mutations
            .iter()
            .map(|mutation| {
                let operation = match mutation {
                    DocumentResolvedMutation::Delete { .. } => ChangeOperation::Delete,
                    DocumentResolvedMutation::Put { precondition, .. } => match precondition {
                        Some(_) => ChangeOperation::Update,
                        None => ChangeOperation::Insert,
                    },
                };
                (
                    mutation.collection().to_string(),
                    RowIdentity::from_user_key(mutation.document_id().to_string()),
                    operation,
                )
            })
            .collect(),
        // Remaining DocumentOp variants are reads or catalog/schema DDL — no row changed.
        PhysicalPlan::Document(_) => Vec::new(),

        // Batch write and truncate: document_id="*" names every row. Per-row
        // events will flood the bus — subscribe via collection_filter.
        PhysicalPlan::Timeseries(TimeseriesOp::Ingest { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Insert)]
        }
        PhysicalPlan::Timeseries(TimeseriesOp::Truncate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Delete)]
        }
        // Scan and the resolve pass are reads — no row changed.
        // A refresh cut and partition maintenance change no row either.
        PhysicalPlan::Timeseries(
            TimeseriesOp::Scan { .. }
            | TimeseriesOp::ResolveIngest(_)
            | TimeseriesOp::RefreshAggregate { .. }
            | TimeseriesOp::Partitions { .. }
            | TimeseriesOp::ReadAggregate { .. },
        ) => Vec::new(),

        PhysicalPlan::Kv(op) => super::kv::kv_change_meta(op),

        // `spatial` rows are stored via the same `ColumnarOp` path as `columnar`.
        PhysicalPlan::Columnar(ColumnarOp::Insert { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Insert)]
        }
        // The resolved-row-set forms are the same statements, same CDC event.
        PhysicalPlan::Columnar(ColumnarOp::Update { collection, .. })
        | PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Update)]
        }
        PhysicalPlan::Columnar(ColumnarOp::Delete { collection, .. })
        | PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete { collection, .. })
        | PhysicalPlan::Columnar(ColumnarOp::Truncate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Delete)]
        }
        // Scan / MaterializeScan are reads — no row changed.
        PhysicalPlan::Columnar(_) => Vec::new(),

        // Array cells are data-bearing rows, not an index — need CDC.
        PhysicalPlan::Array(ArrayOp::Put { array_id, .. }) => {
            vec![(
                array_change_name(array_id),
                every_row(),
                ChangeOperation::Insert,
            )]
        }
        PhysicalPlan::Array(ArrayOp::Delete { array_id, .. }) => {
            vec![(
                array_change_name(array_id),
                every_row(),
                ChangeOperation::Delete,
            )]
        }
        // Remaining ArrayOp variants are reads or maintenance — no user-data row changed.
        PhysicalPlan::Array(_) => Vec::new(),

        // Implicit edges mirror a document INSERT that already published the event.
        // `GRAPH INSERT EDGE` and `SetNodeLabels`/`RemoveNodeLabels` are known CDC gaps.
        PhysicalPlan::Graph(_) => Vec::new(),

        // Vector is normally a Document secondary index — publishing here will duplicate.
        // The direct write family is the exception: the sole writes for a vector-primary
        // collection. The row's identity is its PK-bound surrogate, rendered as the decimal
        // surrogate, which is what a sidecar read reports as the row id.
        PhysicalPlan::Vector(
            VectorOp::DirectUpsert {
                collection,
                surrogate,
                ..
            }
            | VectorOp::DirectInsert {
                collection,
                surrogate,
                ..
            }
            | VectorOp::DirectInsertIfAbsent {
                collection,
                surrogate,
                ..
            },
        ) => vec![(
            collection.to_string(),
            StorageKey::for_surrogate(*surrogate).to_identity(),
            ChangeOperation::Insert,
        )],
        // One event per row of the page, reported like its point write.
        PhysicalPlan::Vector(VectorOp::DirectBatchWrite {
            collection, rows, ..
        }) => rows
            .iter()
            .map(|row| {
                (
                    collection.to_string(),
                    StorageKey::for_surrogate(row.surrogate).to_identity(),
                    ChangeOperation::Insert,
                )
            })
            .collect(),
        PhysicalPlan::Vector(VectorOp::DirectDelete {
            collection,
            targets,
            ..
        }) => vector_target_events(collection, targets, ChangeOperation::Delete),
        PhysicalPlan::Vector(VectorOp::DirectTruncate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Delete)]
        }
        PhysicalPlan::Vector(VectorOp::DirectUpdate {
            collection,
            targets,
            ..
        }) => vector_target_events(collection, targets, ChangeOperation::Update),
        PhysicalPlan::Vector(VectorOp::ResolvedDirectWrite {
            collection,
            mutations,
            ..
        }) => vector_resolved_change_meta(&collection.to_string(), mutations),
        // The resolve pass reads; the rows it decides are published by the
        // resolved write that applies them.
        PhysicalPlan::Vector(_) => Vec::new(),

        // Spatial R-tree writes are index maintenance for a row already published
        // via `PhysicalPlan::Columnar` above.
        PhysicalPlan::Spatial(_) => Vec::new(),

        // FTS writes are BM25 index maintenance for a row that already published its event.
        PhysicalPlan::Text(_) => Vec::new(),

        // CRDT is data-bearing (Loro-backed content), so mutating ops need CDC.
        PhysicalPlan::Crdt(CrdtOp::Apply {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Insert,
        )],
        PhysicalPlan::Crdt(CrdtOp::ListInsert {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Insert,
        )],
        PhysicalPlan::Crdt(CrdtOp::ListDelete {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Delete,
        )],
        PhysicalPlan::Crdt(CrdtOp::ListMove {
            collection,
            document_id,
            ..
        })
        | PhysicalPlan::Crdt(CrdtOp::RestoreToVersion {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Update,
        )],
        // Collection-wide snapshot import: no single document identity.
        PhysicalPlan::Crdt(CrdtOp::ImportSnapshot { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Update)]
        }
        // Full replace = Insert, partial update = Update.
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            collection,
            document_id,
            partial,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            if *partial {
                ChangeOperation::Update
            } else {
                ChangeOperation::Insert
            },
        )],
        PhysicalPlan::Crdt(CrdtOp::DocDelete {
            collection,
            document_id,
            ..
        }) => vec![(
            collection.to_string(),
            RowIdentity::from_user_key(document_id.clone()),
            ChangeOperation::Delete,
        )],
        PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
            collection,
            targets,
            ..
        }) => targets
            .iter()
            .map(|target| {
                (
                    collection.to_string(),
                    RowIdentity::from_user_key(target.document_id.clone()),
                    ChangeOperation::Delete,
                )
            })
            .collect(),
        PhysicalPlan::Crdt(CrdtOp::DocTruncate { collection, .. }) => {
            vec![(collection.to_string(), every_row(), ChangeOperation::Delete)]
        }
        // Remaining CrdtOp variants are reads, history maintenance, or config/DDL.
        PhysicalPlan::Crdt(_) => Vec::new(),

        // Query: joins, aggregates, coordinator Exchange nodes are read-only.
        PhysicalPlan::Query(_) => Vec::new(),

        // Publishes the same events its constituent writes will emit under autocommit.
        PhysicalPlan::Meta(MetaOp::TransactionBatch { plans, .. }) => plans
            .iter()
            .flat_map(|plan| extract_write_metadata(plan, _tenant_id))
            .collect(),
        // A committed transaction's redo publishes the rows it installs.
        PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo { redo, .. }) => redo_change_meta(redo),
        PhysicalPlan::Meta(_) => Vec::new(),

        // A coordinator op publishes nothing itself: each shard's committed
        // array write publishes as its replicas apply it.
        PhysicalPlan::ClusterArray(op) => cluster_array_change_meta(op),
        PhysicalPlan::ClusterEvent(_) => Vec::new(),
    }
}

#[cfg(test)]
#[path = "extract_tests.rs"]
mod tests;
