// SPDX-License-Identifier: BUSL-1.1

//! The resolve of a committing transaction: turns its staged post-images
//! into the lists of one replayable `RedoRecord`, without mutating base.
//! Overlay-driven serializers (KV, Document, Graph, Columnar,
//! vector-primary) read the
//! post-image the transaction was shown from the staging overlay, so replay
//! installs it verbatim. Plan-driven serializers (HNSW Vector, Array,
//! Timeseries, Spatial, CRDT, Text) carry absolute or append-only writes and
//! serialize from the plan node instead.

use std::collections::{BTreeMap, BTreeSet};

use nodedb_physical::physical_plan::PhysicalPlan;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::stage_write::GRAPH_LABEL_COLL_KEY;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

use super::classify::{
    ColumnarCollections, OverlayResolveTargets, classify_columnar_op, classify_document_op,
    classify_kv_op,
};
use super::columnar_image::ColumnarCollectionImages;
use super::doc_ordinal::DocOrdinals;
use super::edge_ordinal::{EdgeOrdinals, StoredEdges};
use super::graph::EdgeIdentityKey;
use super::sink::{OpSink, RedoSink};
use super::vector_primary::VectorPrimaryCollections;
use super::{
    array, columnar_image, crdt, document, document_truncate, graph, kv, spatial, text, vector,
};

impl CoreLoop {
    /// Resolve a committing transaction's staged writes into the row-sized
    /// lists of its redo. Reads the overlay by `&` and never mutates any
    /// base engine. A session transaction and a Calvin transaction stage
    /// the same way, so both resolve here.
    ///
    /// It checks no guard. A Calvin transaction checks its guards when it
    /// stages, once its locks are granted, and it holds them until its
    /// flush. Every Calvin writer of guarded state holds a key the guard
    /// holds:
    /// - A node delete's guard holds its node's lock pair. Every edge write,
    ///   single or batched, holds the lock pair of both endpoints.
    /// - A presence guard holds the key of every document it names, stored
    ///   or not, and the collection key. Every CRDT document writer holds
    ///   its document's id key, bound or not. Every collection-wide write
    ///   holds the collection key.
    ///
    /// Locks are granted in sequence order. So every lower writer of guarded
    /// state flushed before the guard ran, and no higher one flushes before
    /// this flush. A resolve check also sees the transaction's own
    /// writes: another participant on the same core can flush its edge
    /// deletes first, and one edge store holds both homes of an edge.
    ///
    /// Every sub-record, row change and row source goes into `sink` as it
    /// is made, and the resolve keeps none of them.
    pub(super) fn resolve_txn_into(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        plans: &[PhysicalPlan],
        sink: &mut RedoSink,
    ) -> crate::Result<()> {
        let kv_collections = self.resolve_txn_ops(task, tid, txn_id, plans, sink)?;
        self.push_trigger_body_sources(task, tid, txn_id, &kv_collections, sink);
        Ok(())
    }

    /// Record trigger-body row sources on `sink` from `txn_overlays`.
    pub(super) fn push_trigger_body_sources(
        &self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        kv_collections: &BTreeSet<String>,
        sink: &mut RedoSink,
    ) {
        let body = self
            .txn_overlays
            .get(&txn_id)
            .map(|overlay| overlay.body_writes(task.request.database_id, TenantId::new(tid)))
            .unwrap_or_default();
        let trigger = crate::event::EventSource::Trigger;
        let body_rows = body.rows.into_iter().map(|(collection, row)| {
            let row = if kv_collections.contains(collection.as_str()) {
                crate::data::executor::handlers::transaction::stage_write::unhex_key(&row)
                    .map(|key| String::from_utf8_lossy(&key).into_owned())
                    .unwrap_or(row)
            } else {
                row
            };
            (collection, row)
        });
        use crate::wal::redo::row_sources::{group_rows, whole_collections};
        for group in whole_collections(trigger, body.collections) {
            sink.push_source(group);
        }
        for group in group_rows(trigger, body_rows) {
            sink.push_source(group);
        }
    }

    /// [`Self::resolve_txn_into`] into memory: every list of the redo.
    #[cfg(test)]
    pub(super) fn resolve_txn_lists(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        plans: &[PhysicalPlan],
    ) -> crate::Result<ResolvedLists> {
        let mut sink = RedoSink::memory();
        self.resolve_txn_into(task, tid, txn_id, plans, &mut sink)?;
        match sink.finish()?.output {
            super::sink::SinkOutput::Memory(lists) => Ok(lists),
            super::sink::SinkOutput::Spill { parts, .. } => Err(crate::Error::Internal {
                detail: format!("a memory resolve sink finished as a spill sink of {parts} parts"),
            }),
        }
    }

    /// Build the ordered redo sub-records for a transaction's staged
    /// post-images, with the net change of every document and KV row they
    /// write. Walks the plan once to classify every op and collect the
    /// touched KV collections; serializes from the overlay, not the plan.
    fn resolve_txn_ops(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        plans: &[PhysicalPlan],
        ops: &mut RedoSink,
    ) -> crate::Result<BTreeSet<String>> {
        let sub_record_budget = ops.sub_record_budget();
        let mut kv_collections: BTreeSet<String> = BTreeSet::new();
        let mut doc_collections: BTreeSet<String> = BTreeSet::new();
        let mut graph_collections: BTreeSet<String> = BTreeSet::new();
        let mut edge_surrogates: BTreeMap<EdgeIdentityKey, graph::EdgeResolveState> =
            BTreeMap::new();
        let mut columnar_collections: ColumnarCollections = BTreeMap::new();
        let mut vector_primary_collections: VectorPrimaryCollections = BTreeMap::new();

        // Plan-driven serializers emit into `ops` during this walk; overlay-driven
        // serializers only collect collections here, serialized in phase two below.
        // The declared primary key of each truncated document collection,
        // from the plan: names every removed base row in its redo entry.
        let truncate_primary_keys = document_truncate::truncate_declared_primary_keys(plans);
        // Unkeyed timeseries ingests seen per collection, the schema each
        // collection's last ingest resolved to, and each collection's last
        // truncate, in plan order.
        let mut timeseries_state = super::timeseries::TimeseriesResolveState::for_plans(plans);

        for (index, plan) in plans.iter().enumerate() {
            timeseries_state.plan_index = index;
            match plan {
                // KV: overlay-backed serializer. Read ops stage nothing and are
                // skipped; row-level writes contribute their collection.
                PhysicalPlan::Kv(op) => classify_kv_op(op, &mut kv_collections)?,

                // Document: staged point/bulk writes contribute their collection;
                // join/merge DML has no overlay post-image and errors.
                PhysicalPlan::Document(op) => classify_document_op(op, &mut doc_collections)?,

                // Graph: overlay carries edge identity/properties but not the
                // endpoint surrogates a redo put needs, so those come from the plan.
                PhysicalPlan::Graph(op) => {
                    graph::classify_graph_op(op, &mut graph_collections, &mut edge_surrogates)?
                }

                // Plan-driven: a CRDT write resolves to the intent record its
                // autocommit form journals.
                PhysicalPlan::Crdt(op) => crdt::serialize_crdt_op(op, ops)?,

                // Plan-driven: an FTS write resolves to the posting record its
                // autocommit form journals.
                PhysicalPlan::Text(op) => text::serialize_text_op(op, ops)?,

                // Read-only families: scans, joins, aggregates, exchange, and
                // maintenance ops carry no persisted post-image. A RESTORE
                // batch serializes from the plan after the staged writes.
                PhysicalPlan::Query(_) | PhysicalPlan::Meta(_) => {}

                // Plan-driven: each op serializes from the plan node, skips, or
                // errors. A vector-primary direct write only registers its
                // collection; its staged row is serialized from the overlay.
                PhysicalPlan::Vector(op) => vector::serialize_vector_op(
                    op,
                    ops,
                    &mut vector_primary_collections,
                    sub_record_budget,
                )?,
                PhysicalPlan::Array(op) => array::serialize_array_op(op, ops)?,
                PhysicalPlan::Timeseries(op) => {
                    self.serialize_timeseries_op(task, tid, txn_id, op, &mut timeseries_state, ops)?
                }

                // Columnar: every write is staged per surrogate, so the image
                // the transaction was shown is serialized from the overlay.
                PhysicalPlan::Columnar(op) => classify_columnar_op(op, &mut columnar_collections)?,

                // Spatial `Insert`/`Delete` plan nodes carry the complete absolute
                // post-image, so they serialize from the plan node, not an overlay.
                PhysicalPlan::Spatial(op) => spatial::serialize_spatial_op(op, ops)?,

                // Coordinator-only op; never legal on the Data Plane.
                PhysicalPlan::ClusterArray(_) | PhysicalPlan::ClusterEvent(_) => {
                    return Err(super::admit::control_plane_only_op());
                }
            }
        }

        self.classify_overlay_only_collections(
            task.request.database_id,
            tid,
            txn_id,
            plans,
            &mut OverlayResolveTargets {
                kv: &mut kv_collections,
                doc: &mut doc_collections,
                columnar: &mut columnar_collections,
                vector_primary: &mut vector_primary_collections,
            },
        );
        let reads_overlay = !kv_collections.is_empty()
            || !doc_collections.is_empty()
            || !graph_collections.is_empty()
            || !columnar_collections.is_empty()
            || !vector_primary_collections.is_empty()
            || plans.iter().any(graph::is_label_write);
        self.serialize_overlay_ops(
            task,
            tid,
            txn_id,
            OverlayOpsParams {
                kv_collections: &kv_collections,
                doc_collections: &doc_collections,
                graph_collections: &graph_collections,
                edge_surrogates: &edge_surrogates,
                columnar_collections: &columnar_collections,
                vector_primary_collections: &vector_primary_collections,
                truncate_primary_keys: &truncate_primary_keys,
                ts_resolved_schemas: &timeseries_state.resolved_schemas,
                reads_overlay,
            },
            ops,
        )?;
        self.serialize_truncated_edges(plans, ops)?;
        self.resolve_row_changes(
            task.request.database_id,
            tid,
            txn_id,
            &super::row_changes::StagedRowCollections {
                documents: &doc_collections,
                kv: &kv_collections,
                columnar: &columnar_collections,
                vector_primary: &vector_primary_collections,
                plans,
            },
            ops,
        )?;
        // A RESTORE batch stages nothing: its rows and edge versions come
        // from the plan, after every staged write of the transaction.
        self.open_restored_arrays(plans)?;
        self.serialize_restored_batches(task.request.database_id, tid, plans, ops)?;
        Ok(kv_collections)
    }

    /// Emit all overlay-backed sub-records (KV, Document, Columnar,
    /// VectorPrimary, Graph edges, Node labels) in deterministic order.
    pub(super) fn serialize_overlay_ops(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        params: OverlayOpsParams<'_>,
        ops: &mut RedoSink,
    ) -> crate::Result<()> {
        let sub_record_budget = ops.sub_record_budget();
        self.require_staging_overlay(txn_id, params.reads_overlay)?;

        if self.txn_overlays.contains_key(&txn_id) {
            for collection in params.ts_resolved_schemas.keys() {
                self.ts_resolve_holds
                    .entry((
                        task.request.database_id,
                        TenantId::new(tid),
                        collection.clone(),
                    ))
                    .or_default()
                    .insert(txn_id);
            }
        }

        let txn_ordinal = self.txn_system_ordinal(txn_id);
        let database_id = task.request.database_id;

        if let Some(overlay) = self.txn_overlays.get(&txn_id) {
            for collection in params.kv_collections {
                let coll_key = (
                    task.request.database_id,
                    TenantId::new(tid),
                    collection.clone(),
                );
                if overlay.is_truncated(&coll_key) {
                    kv::serialize_kv_truncate(collection, ops)?;
                }
                kv::serialize_kv_collection(overlay, &coll_key, collection, ops)?;
            }
            for collection in params.doc_collections {
                let coll_key = (
                    task.request.database_id,
                    TenantId::new(tid),
                    collection.clone(),
                );
                let strict_schema =
                    self.resolve_strict_schema(task.request.database_id.as_u64(), tid, collection);
                let ordinals = DocOrdinals::new(
                    &self.sparse,
                    database_id.as_u64(),
                    tid,
                    collection,
                    txn_ordinal,
                );
                if overlay.is_truncated(&coll_key) {
                    self.serialize_truncated_base_rows(
                        document_truncate::TruncatedCollection {
                            overlay,
                            coll_key: &coll_key,
                            strict_schema: strict_schema.as_ref(),
                            declared_primary_key: params
                                .truncate_primary_keys
                                .get(collection.as_str())
                                .and_then(|pk| pk.as_deref()),
                            ordinals: &ordinals,
                        },
                        ops,
                    )?;
                }
                document::serialize_document_collection(
                    document::StagedDocuments {
                        overlay,
                        coll_key: &coll_key,
                        strict_schema: strict_schema.as_ref(),
                    },
                    &mut |surrogate| ordinals.for_staged_row(surrogate),
                    &mut |surrogate| ordinals.valid_for_staged_row(surrogate),
                    ops,
                )?;
            }
        }
        self.serialize_staged_image_collections(
            task,
            ResolvingTxn {
                id: txn_id,
                tid,
                ordinal: txn_ordinal,
                sub_record_budget,
            },
            params.columnar_collections,
            params.vector_primary_collections,
            ops,
        )?;
        if let Some(graph_overlay) = self.graph_txn_overlays.get(&txn_id) {
            let candidate = self
                .apply_scope
                .calvin_txn_ordinal
                .unwrap_or_else(|| self.hlc.next_ordinal());
            let txn_ordinal = graph_overlay.freeze_system_from(candidate);
            let ordinals = EdgeOrdinals::above_stored(
                txn_ordinal,
                StoredEdges {
                    store: &self.edge_store,
                    database_id: task.request.database_id,
                    tenant_id: TenantId::new(tid),
                },
            );
            for collection in params.graph_collections {
                let coll_key = (
                    task.request.database_id,
                    TenantId::new(tid),
                    collection.clone(),
                );
                graph::serialize_graph_collection(
                    graph_overlay,
                    &coll_key,
                    collection,
                    params.edge_surrogates,
                    &self.edge_store,
                    &self.crs_context(),
                    &ordinals,
                    ops,
                )?;
            }
            let label_coll_key = (
                task.request.database_id,
                TenantId::new(tid),
                GRAPH_LABEL_COLL_KEY.to_string(),
            );
            let label_ordinal = |node: &str| {
                graph::label_ordinal(
                    &self.edge_store,
                    task.request.database_id,
                    TenantId::new(tid),
                    node,
                    txn_ordinal,
                )
            };
            graph::serialize_node_label_deltas(graph_overlay, &label_coll_key, label_ordinal, ops)?;
        }
        Ok(())
    }

    /// Refuse a session resolve whose writes live in a staging overlay this
    /// core does not hold.
    ///
    /// Every core that stages a write opens the transaction's overlay, so a
    /// missing overlay means the writes were staged on another core or the
    /// overlay was reaped. Resolving would then commit none of them.
    fn require_staging_overlay(&self, txn_id: TxnId, reads_overlay: bool) -> crate::Result<()> {
        if !reads_overlay
            || self.txn_overlays.contains_key(&txn_id)
            || self.graph_txn_overlays.contains_key(&txn_id)
        {
            return Ok(());
        }
        Err(crate::Error::Internal {
            detail: format!(
                "{txn_id} has staged writes but core {} holds no staging overlay for it; \
                 the commit is refused",
                self.core_id
            ),
        })
    }

    /// Serialize the columnar and vector-primary collections the
    /// transaction wrote from its overlay, in collection order.
    fn serialize_staged_image_collections(
        &self,
        task: &ExecutionTask,
        txn: ResolvingTxn,
        columnar: &ColumnarCollections,
        vector_primary: &VectorPrimaryCollections,
        ops: &mut dyn OpSink,
    ) -> crate::Result<()> {
        let ResolvingTxn {
            id: txn_id,
            tid,
            ordinal: txn_ordinal,
            sub_record_budget: budget,
        } = txn;
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(());
        };
        let coll_key = |collection: &str| {
            (
                task.request.database_id,
                TenantId::new(tid),
                collection.to_string(),
            )
        };
        for (collection, schema_bytes) in columnar {
            let key = coll_key(collection);
            // The layout the staged rows were written in: the engine's
            // columns, then each column the transaction added.
            let txn_schema = self.columnar_resolve_schema(&key, txn_id, schema_bytes)?;
            let stamps =
                self.columnar_txn_stamps(overlay, &key, txn_schema.as_ref(), txn_ordinal)?;
            columnar_image::serialize_columnar_collection(
                ColumnarCollectionImages {
                    overlay,
                    coll_key: &key,
                    schema: txn_schema.as_ref(),
                    schema_bytes,
                    stamps: stamps.as_ref(),
                    txn_ordinal: stamps.as_ref().map(|_| txn_ordinal),
                },
                ops,
                budget,
            )?;
        }
        for (collection, writes) in vector_primary {
            self.serialize_vector_primary_collection(
                overlay,
                &coll_key(collection),
                writes,
                ops,
                budget,
            )?;
        }
        Ok(())
    }
}

/// The row-sized lists of one resolved redo, as a memory sink collects
/// them.
#[cfg(test)]
pub(super) struct ResolvedLists {
    pub(super) ops: Vec<crate::wal::RedoSubRecord>,
    pub(super) row_changes: Vec<crate::wal::RedoRowChange>,
    pub(super) row_sources: Vec<crate::wal::RedoRowSource>,
}

/// The transaction a resolve serializes, the system-time ordinal its
/// bitemporal versions take (`txn_system_ordinal`), and the bounded
/// sub-record payload budget.
pub(super) struct OverlayOpsParams<'a> {
    pub kv_collections: &'a BTreeSet<String>,
    pub doc_collections: &'a BTreeSet<String>,
    pub graph_collections: &'a BTreeSet<String>,
    pub edge_surrogates: &'a BTreeMap<EdgeIdentityKey, graph::EdgeResolveState>,
    pub columnar_collections: &'a ColumnarCollections,
    pub vector_primary_collections: &'a VectorPrimaryCollections,
    pub truncate_primary_keys: &'a BTreeMap<String, Option<String>>,
    pub ts_resolved_schemas: &'a std::collections::HashMap<
        String,
        crate::engine::timeseries::columnar_memtable::ColumnarSchema,
    >,
    pub reads_overlay: bool,
}

#[derive(Clone, Copy)]
struct ResolvingTxn {
    id: TxnId,
    tid: u64,
    ordinal: i64,
    sub_record_budget: Option<usize>,
}

#[cfg(test)]
#[path = "entry_tests.rs"]
mod tests;
