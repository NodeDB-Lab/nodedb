// SPDX-License-Identifier: BUSL-1.1

//! Streamed resolve of a multi-part Calvin transaction whose staged plan
//! batches were spilled to `plans.bin`.
//!
//! Reads at most one batch of `PhysicalPlan`s in RAM at a time via
//! [`FrameStreamReader`] and feeds [`RedoSink`] incrementally.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use nodedb_physical::physical_plan::{
    DocumentOp, GraphOp, MetaOp, PhysicalPlan, TimeseriesOp, wire as plan_wire, written_collections,
};

use super::classify::{
    ColumnarCollections, OverlayResolveTargets, classify_columnar_op, classify_document_op,
    classify_kv_op,
};
use super::cursor::{RESOLVE_FILE, remove_resolve_path};
use super::entry::OverlayOpsParams;
use super::graph::EdgeIdentityKey;
use super::part::PartRequest;
use super::row_changes::{
    ArrayChangeTargets, CrdtChangeTargets, StreamedRowCollections, TimeseriesChangeTargets,
};
use super::sink::RedoSink;
use super::timeseries::TimeseriesResolveState;
use super::vector_primary::VectorPrimaryCollections;
use super::{array, crdt, graph, spatial, text, vector};
use crate::bridge::envelope::ErrorCode;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::FrameStreamReader;
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};
use nodedb_physical::physical_plan::ResolvedTxnPart;

impl CoreLoop {
    /// Resolve streamed/spilled plans from `plans_path` into parts, open the
    /// resolve cursor over them, and return part `0`.
    pub(in crate::data::executor) fn resolve_spilled_into_cursor(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        request: PartRequest,
        plans_path: &Path,
    ) -> Result<ResolvedTxnPart, ErrorCode> {
        let txn_id = request.txn_id;
        if let Some(earlier) = self.resolve_cursors.close(txn_id) {
            remove_resolve_path(&earlier)?;
        }
        let path = txn_spill_dir(&self.data_dir, self.core_id, txn_id).join(RESOLVE_FILE);
        let max_part_bytes = usize::try_from(request.max_part_bytes).unwrap_or(usize::MAX);
        let lease = self.spill_quota.lease(TenantId::new(tid), true);
        let mut sink = RedoSink::spill(&path, max_part_bytes, Some(lease));
        let finished = self
            .resolve_spilled_txn_into(task, tid, txn_id, plans_path, &mut sink)
            .and_then(|()| sink.finish());
        self.finish_resolve_cursor(txn_id, &path, finished)
    }

    fn resolve_spilled_txn_into(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        plans_path: &Path,
        sink: &mut RedoSink,
    ) -> crate::Result<()> {
        let kv_collections = self.resolve_spilled_txn_ops(task, tid, txn_id, plans_path, sink)?;
        self.push_trigger_body_sources(task, tid, txn_id, &kv_collections, sink);
        Ok(())
    }

    fn resolve_spilled_txn_ops(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        plans_path: &Path,
        ops: &mut RedoSink,
    ) -> crate::Result<BTreeSet<String>> {
        let (mut ts_state, has_restore) = pre_scan_spilled_plans(plans_path)?;

        let sub_record_budget = ops.sub_record_budget();
        let mut planned_written: BTreeSet<String> = BTreeSet::new();
        let mut kv_collections: BTreeSet<String> = BTreeSet::new();
        let mut doc_collections: BTreeSet<String> = BTreeSet::new();
        let mut graph_collections: BTreeSet<String> = BTreeSet::new();
        let mut edge_surrogates: BTreeMap<EdgeIdentityKey, graph::EdgeResolveState> =
            BTreeMap::new();
        let mut columnar_collections: ColumnarCollections = BTreeMap::new();
        let mut vector_primary_collections: VectorPrimaryCollections = BTreeMap::new();
        let mut truncate_primary_keys: BTreeMap<String, Option<String>> = BTreeMap::new();
        let mut truncated_edge_collections: Vec<String> = Vec::new();
        let mut has_label_write = false;
        let mut crdt_changes = CrdtChangeTargets::default();
        let mut array_changes = ArrayChangeTargets::default();
        let mut ts_changes = TimeseriesChangeTargets::default();

        let mut reader = FrameStreamReader::open(plans_path)?;
        let mut global_index: usize = 0;
        while let Some(frame) = reader.next_row()? {
            let batch = decode_spilled_batch(&frame)?;
            planned_written.extend(written_collections(&batch));
            for plan in &batch {
                ts_state.plan_index = global_index;
                global_index = global_index.saturating_add(1);
                if let PhysicalPlan::Document(DocumentOp::Truncate {
                    collection,
                    declared_primary_key,
                    ..
                }) = plan
                {
                    truncate_primary_keys
                        .insert(collection.to_string(), declared_primary_key.clone());
                }
                if let PhysicalPlan::Graph(GraphOp::TruncateEdges { collection, .. }) = plan {
                    truncated_edge_collections.push(collection.as_str().to_string());
                }
                if graph::is_label_write(plan) {
                    has_label_write = true;
                }
                match plan {
                    PhysicalPlan::Kv(op) => classify_kv_op(op, &mut kv_collections)?,
                    PhysicalPlan::Document(op) => classify_document_op(op, &mut doc_collections)?,
                    PhysicalPlan::Graph(op) => {
                        graph::classify_graph_op(op, &mut graph_collections, &mut edge_surrogates)?
                    }
                    PhysicalPlan::Crdt(op) => {
                        crdt_changes.observe(op);
                        crdt::serialize_crdt_op(op, ops)?;
                    }
                    PhysicalPlan::Text(op) => text::serialize_text_op(op, ops)?,
                    PhysicalPlan::Query(_) | PhysicalPlan::Meta(_) => {}
                    PhysicalPlan::Vector(op) => vector::serialize_vector_op(
                        op,
                        ops,
                        &mut vector_primary_collections,
                        sub_record_budget,
                    )?,
                    PhysicalPlan::Array(op) => {
                        array_changes.observe(op);
                        array::serialize_array_op(op, ops)?;
                    }
                    PhysicalPlan::Timeseries(op) => {
                        ts_changes.observe(op);
                        self.serialize_timeseries_op(task, tid, txn_id, op, &mut ts_state, ops)?;
                    }
                    PhysicalPlan::Columnar(op) => {
                        classify_columnar_op(op, &mut columnar_collections)?
                    }
                    PhysicalPlan::Spatial(op) => spatial::serialize_spatial_op(op, ops)?,
                    PhysicalPlan::ClusterArray(_) | PhysicalPlan::ClusterEvent(_) => {
                        return Err(super::admit::control_plane_only_op());
                    }
                }
            }
        }
        drop(reader);

        self.classify_overlay_only_collections_with_planned(
            task.request.database_id,
            tid,
            txn_id,
            &planned_written,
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
            || has_label_write;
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
                ts_resolved_schemas: &ts_state.resolved_schemas,
                reads_overlay,
            },
            ops,
        )?;
        for collection in &truncated_edge_collections {
            self.emit_truncated_edge_cut(collection, ops)?;
        }
        self.resolve_streamed_row_changes(
            task.request.database_id,
            tid,
            txn_id,
            &StreamedRowCollections {
                documents: &doc_collections,
                kv: &kv_collections,
                columnar: &columnar_collections,
                vector_primary: &vector_primary_collections,
                crdt: &crdt_changes,
                array: &array_changes,
                timeseries: &ts_changes,
            },
            ops,
        )?;
        if has_restore {
            let mut reader = FrameStreamReader::open(plans_path)?;
            while let Some(frame) = reader.next_row()? {
                let batch = decode_spilled_batch(&frame)?;
                for plan in &batch {
                    if let PhysicalPlan::Meta(MetaOp::RestoreRedo(restore)) = plan {
                        self.open_restored_batch_arrays(restore)?;
                        self.serialize_restored_batch(task.request.database_id, tid, restore, ops)?;
                    }
                }
            }
        }
        Ok(kv_collections)
    }
}

fn decode_spilled_batch(frame: &[u8]) -> crate::Result<Vec<PhysicalPlan>> {
    plan_wire::decode_batch(frame).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("resolve streamed plans decode: {e}"),
    })
}

fn pre_scan_spilled_plans(plans_path: &Path) -> crate::Result<(TimeseriesResolveState, bool)> {
    let mut state = TimeseriesResolveState::default();
    let mut has_restore = false;
    let mut reader = FrameStreamReader::open(plans_path)?;
    let mut index: usize = 0;
    while let Some(frame) = reader.next_row()? {
        let batch = decode_spilled_batch(&frame)?;
        for plan in &batch {
            if let PhysicalPlan::Timeseries(TimeseriesOp::Truncate { collection, .. }) = plan {
                state
                    .last_truncate
                    .insert(collection.as_str().to_owned(), index);
            }
            if matches!(plan, PhysicalPlan::Meta(MetaOp::RestoreRedo(_))) {
                has_restore = true;
            }
            index = index.saturating_add(1);
        }
    }
    Ok((state, has_restore))
}
