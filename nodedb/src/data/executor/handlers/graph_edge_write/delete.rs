// SPDX-License-Identifier: BUSL-1.1

//! `EdgeDelete`: single-edge tombstone, with optional transactional undo.

use tracing::debug;

use crate::bridge::envelope::{EdgeImage, ErrorCode, Response, WriteSetEntry};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

use crate::data::executor::handlers::transaction::undo::UndoEntry;
use crate::data::executor::handlers::transaction::undo::edge_write::EdgeTarget;

use super::shared::{EdgeDeleteParams, owns_logical_edge_stats};

impl CoreLoop {
    pub(in crate::data::executor) fn execute_edge_delete(
        &mut self,
        task: &ExecutionTask,
        params: EdgeDeleteParams<'_>,
    ) -> Response {
        self.execute_edge_delete_with_undo(task, params, None)
    }

    /// Edge delete with optional transactional compensation.
    ///
    /// The `UndoEntry::EdgeWrite` is recorded once the tombstone and its CSR
    /// change both stand, never before: it names the tombstone version, and a
    /// rollback removes exactly that version.
    ///
    /// The RLS write policy is decided against that same pre-image and BEFORE
    /// the tombstone: the row a policy governs is the edge that exists now, and
    /// a delete the policy rejects must leave the edge in place.
    ///
    /// The bitemporal edge store always appends a tombstone version on
    /// success, whether or not a live edge existed. The affected count is 1
    /// when the tombstone ended a live edge, as the edge store judges it
    /// without the tombstone's own key, and 0 when the edge was already
    /// absent. A cross-shard edge's second home on one core re-applies the
    /// same tombstone and reports the same answer.
    pub(in crate::data::executor) fn execute_edge_delete_with_undo(
        &mut self,
        task: &ExecutionTask,
        params: EdgeDeleteParams<'_>,
        undo: Option<&mut Vec<UndoEntry>>,
    ) -> Response {
        let EdgeDeleteParams {
            tid,
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
            src_surrogate,
            dst_surrogate,
            rls_write_check,
            precondition,
        } = params;
        debug!(core = self.core_id, tid, %collection, %src_id, %label, %dst_id, %edge_id, "edge delete");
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

        // The pre-image is always read: the RLS write gate needs it for any
        // non-admit-all policy. A pre-image read error refuses the delete:
        // read as absent, it would admit the delete without the policy.
        let old_properties = match self.edge_store.get_edge_with_id(
            database_id,
            TenantId::new(tid),
            collection,
            src_id,
            label,
            dst_id,
            edge_id,
        ) {
            Ok(properties) => properties,
            Err(e) => return self.response_error(task, ErrorCode::from(e)),
        };

        // The policy was decided against another image of this edge: the
        // caller resolves again.
        if !precondition.admits(old_properties.as_deref()) {
            return self.response_error(task, ErrorCode::OllpRetryRequired);
        }

        if let Err(error) = crate::data::executor::handlers::rls_write_gate::admit_edge_properties(
            rls_write_check,
            old_properties.as_deref(),
            tid,
            collection,
            &self.crs_context(),
        ) {
            return self.response_error(task, error);
        }

        let stamp = match self.graph_write_stamp() {
            Ok(stamp) => stamp,
            Err(e) => return self.response_error(task, e),
        };
        let ord = stamp.system_from;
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
        // reversal of a tombstone the CSR refuses below.
        let csr_prior = self.capture_edge_csr(&target);
        use crate::engine::graph::edge_store::EdgeRef;
        match self.edge_store.soft_delete_edge_recorded(
            EdgeRef::new(
                task.request.database_id,
                TenantId::new(tid),
                collection,
                src_id,
                label,
                dst_id,
            )
            .with_id(edge_id),
            stamp,
            owns_logical_edge_stats(task, src_id),
        ) {
            Ok(tombstone) => {
                self.historical_csr.note_version(
                    task.request.database_id,
                    TenantId::new(tid),
                    collection,
                    ord,
                );
                let current = tombstone.current.clone();
                let removed_live = tombstone.ended_live_edge();
                let edge_undo = target.undo(tombstone, csr_prior);
                // The CSR follows what the edge resolves to: a tombstone a
                // TRUNCATE hides, or one below a newer version, leaves the
                // edge as it was. A CSR refusal takes the tombstone back out,
                // so the edge store and the CSR never disagree.
                if let Err(e) = self.mirror_edge_csr(
                    database_id,
                    tid,
                    (src_id, label, dst_id, edge_id),
                    collection,
                    current.as_deref(),
                ) {
                    let code = self.reverse_edge_write(edge_undo, e);
                    return self.response_error(task, code);
                }
                // The tombstone is written whether or not the edge was live,
                // so the undo that removes it is recorded either way.
                if let Some(undo) = undo {
                    undo.push(UndoEntry::EdgeWrite(Box::new(edge_undo)));
                }
                self.checkpoint_coordinator.mark_dirty("sparse", 1);
                if removed_live {
                    self.count_edge_removed(task, src_id);
                }
                if let Err(e) =
                    self.note_edge_write(task, tid, collection, src_id, label, dst_id, edge_id)
                {
                    return self.response_error(task, e);
                }
                // CDC: emit after `note_edge_write` so the event LSN matches
                // this edge's WAL LSN (the WAL-replay reconstruction key).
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
                        op: crate::event::WriteOp::Delete,
                        properties: None,
                    },
                );
                let mut response = self.response_affected(task, u64::from(removed_live));
                // The tombstone's ordinal was decided here, so the tombstone is
                // journalled after apply at exactly that ordinal.
                response.write_set = vec![WriteSetEntry::edge(EdgeImage::Delete(
                    crate::wal::EdgeDeleteRedo {
                        collection: collection.to_string(),
                        src_id: src_id.to_string(),
                        label: label.to_string(),
                        dst_id: dst_id.to_string(),
                        edge_id: edge_id.to_string(),
                        src_surrogate: src_surrogate.as_u32(),
                        dst_surrogate: dst_surrogate.as_u32(),
                        system_from: Some(ord),
                        applied: (stamp.applied != ord).then_some(stamp.applied),
                    },
                ))];
                response
            }
            Err(e) => self.response_error(task, ErrorCode::from(e)),
        }
    }
}

#[cfg(test)]
#[path = "delete_tests.rs"]
mod tests;
