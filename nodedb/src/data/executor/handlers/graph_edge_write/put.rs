// SPDX-License-Identifier: BUSL-1.1

//! `EdgePut`: single-edge upsert, with optional transactional undo.

use tracing::debug;

use crate::bridge::envelope::{EdgeImage, ErrorCode, Response, WriteSetEntry};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::edge_write::EdgeTarget;

use super::shared::{EdgePutParams, owns_logical_edge_stats};

impl CoreLoop {
    pub(in crate::data::executor) fn execute_edge_put(
        &mut self,
        task: &ExecutionTask,
        params: EdgePutParams<'_>,
    ) -> Response {
        self.execute_edge_put_with_undo(task, params, None)
    }

    /// Edge upsert with optional transactional compensation.
    ///
    /// When `undo` is `Some`, the `UndoEntry::EdgeWrite` is recorded once the
    /// edge-store version and its CSR edge both stand. It names the version
    /// the put added, so a rollback removes exactly that version.
    ///
    /// A CSR refusal after the version is stored takes the version back out,
    /// so the edge store never holds an edge the CSR misses.
    ///
    /// A put writes a new edge-store version and makes the CSR edge live with
    /// the weight in `properties`, so a successful put always reports exactly
    /// one edge affected.
    pub(in crate::data::executor) fn execute_edge_put_with_undo(
        &mut self,
        task: &ExecutionTask,
        params: EdgePutParams<'_>,
        undo: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        let EdgePutParams {
            tid,
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            properties,
            src_surrogate,
            dst_surrogate,
            valid_from_ms,
            valid_until_ms,
        } = params;
        debug!(core = self.core_id, tid, %collection, %src_id, %label, %dst_id, %edge_id, "edge put");
        let database_id = task.request.database_id.as_u64();
        if let Err(refusal) = crate::data::executor::row_image_limit::check_edge_id(edge_id) {
            return self.response_error(task, refusal);
        }
        // Both endpoints carry the surrogate their coordinator bound.
        for surrogate in [src_surrogate, dst_surrogate] {
            if let Some(refusal) =
                crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                    "graph", collection, surrogate,
                )
            {
                return self.response_error(task, refusal);
            }
        }
        // The edge's version journals in one write-set part, so its
        // properties are held to the row image limit before anything is
        // written.
        if let Err(refusal) = crate::data::executor::row_image_limit::check_edge(
            collection, src_id, label, dst_id, properties,
        ) {
            return self.response_error(task, refusal);
        }

        // A decided ordinal marks a committed version that replay or a
        // committed-redo install writes again. The dangling rule admits new
        // writes only: replay runs the document arm before the graph arm, so
        // the tracker already names nodes a later record deletes.
        let committed_version = self.apply_scope.graph_system_from.is_some();
        if !committed_version && self.is_node_deleted(database_id, tid, collection, src_id) {
            return self.response_error(
                task,
                ErrorCode::RejectedDanglingEdge {
                    missing_node: src_id.to_string(),
                },
            );
        }
        if !committed_version && self.is_node_deleted(database_id, tid, collection, dst_id) {
            return self.response_error(
                task,
                ErrorCode::RejectedDanglingEdge {
                    missing_node: dst_id.to_string(),
                },
            );
        }

        let stamp = match self.graph_write_stamp() {
            Ok(stamp) => stamp,
            Err(e) => return self.response_error(task, e),
        };
        let ord = stamp.system_from;
        // A `VALID_TIME` the write names wins. An edge that names none is
        // valid for all time, `[i64::MIN, i64::MAX)`, on every replica alike.
        let valid_from_ms = valid_from_ms.unwrap_or(i64::MIN);
        let valid_until_ms = valid_until_ms.unwrap_or(i64::MAX);
        if valid_until_ms <= valid_from_ms {
            return self.response_error(
                task,
                crate::Error::BadRequest {
                    detail: format!(
                        "edge ({src_id})-[{label}]->({dst_id}) valid time [{valid_from_ms}, \
                         {valid_until_ms}) is empty"
                    ),
                },
            );
        }
        let target = EdgeTarget {
            database_id,
            tid,
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
        };
        // The CSR state a reversal puts back: a transaction rollback, or the
        // reversal of a version the CSR refuses below.
        let csr_prior = self.capture_edge_csr(&target);
        use crate::engine::graph::edge_store::EdgeRef;
        match self.edge_store.put_edge_version_recorded(
            EdgeRef::new(
                task.request.database_id,
                TenantId::new(tid),
                collection,
                src_id,
                label,
                dst_id,
            )
            .with_id(edge_id)
            .with_surrogates(src_surrogate, dst_surrogate),
            properties,
            stamp,
            valid_from_ms,
            valid_until_ms,
            owns_logical_edge_stats(task, src_id),
        ) {
            Ok(version) => {
                // A version at or below a cached historical cut changes what
                // that cut reads.
                self.historical_csr.note_version(
                    task.request.database_id,
                    TenantId::new(tid),
                    collection,
                    ord,
                );
                let current = version.current.clone();
                let edge_undo = target.undo(version, csr_prior);
                // The CSR follows what the edge resolves to: a version a
                // TRUNCATE hides, or one below a newer version, leaves the
                // edge as it was.
                let csr_result = self.mirror_edge_csr(
                    database_id,
                    tid,
                    (src_id, label, dst_id, edge_id),
                    collection,
                    current.as_deref(),
                );
                match csr_result {
                    Ok(()) => {
                        // The version and its CSR edge both stand, so a
                        // transaction rollback reverses them together.
                        if let Some(undo) = undo {
                            undo.push(UndoEntry::EdgeWrite(Box::new(edge_undo)));
                        }
                        let partition = self.csr_partition_mut(database_id, tid);
                        // Populate the per-collection node surrogates so future
                        // traversals and fusion reads resolve collection-scoped identities.
                        partition.set_node_surrogate(collection, src_id, src_surrogate);
                        partition.set_node_surrogate(collection, dst_id, dst_surrogate);
                        self.checkpoint_coordinator.mark_dirty("sparse", 1);
                        self.count_edge_written(task, src_id);
                        if let Err(e) = self
                            .note_edge_write(task, tid, collection, src_id, label, dst_id, edge_id)
                        {
                            return self.response_error(task, e);
                        }
                        // CDC: emit after `note_edge_write` so the core
                        // watermark (the event's LSN) already reflects this
                        // edge's WAL LSN, matching the WAL-replay reconstruction.
                        self.emit_graph_edge_event(
                            task,
                            crate::data::executor::core_loop::event_emit::GraphEdgeEvent {
                                collection,
                                src_id,
                                label,
                                dst_id,
                                edge_id,
                                src_surrogate,
                                dst_surrogate,
                                op: crate::event::WriteOp::Insert,
                                properties: Some(properties),
                            },
                        );
                        let mut response = self.response_affected(task, 1);
                        // The version's ordinal was decided here, so the version
                        // is journalled after apply at exactly that ordinal.
                        response.write_set = vec![WriteSetEntry::edge(EdgeImage::Put(
                            crate::wal::EdgePutRedo {
                                collection: collection.to_string(),
                                src_id: src_id.to_string(),
                                label: label.to_string(),
                                dst_id: dst_id.to_string(),
                                edge_id: edge_id.to_string(),
                                properties: properties.to_vec(),
                                src_surrogate: src_surrogate.as_u32(),
                                dst_surrogate: dst_surrogate.as_u32(),
                                system_from: Some(ord),
                                applied: (stamp.applied != ord).then_some(stamp.applied),
                                valid_from_ms: Some(valid_from_ms),
                                valid_until_ms: Some(valid_until_ms),
                            },
                        ))];
                        response
                    }
                    // The CSR never misses a stored edge: the version the CSR
                    // refused is taken back out of the edge store.
                    Err(e) => {
                        let code = self.reverse_edge_write(edge_undo, e);
                        self.response_error(task, code)
                    }
                }
            }
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "put_tests.rs"]
mod tests;
