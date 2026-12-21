// SPDX-License-Identifier: BUSL-1.1

//! `EdgePutBatch`: batched edge insert in a single SPSC round-trip.

use tracing::debug;

use crate::bridge::envelope::{EdgeImage, ErrorCode, Response, WriteSetEntry};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::undo::edge_write::{EdgeTarget, EdgeWriteUndo};
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

use super::shared::{check_batch_collections, owns_logical_edge_stats};

impl CoreLoop {
    /// Apply a batched edge insert in a single SPSC round-trip. The batch
    /// writes every edge or none: a refusal after some edges landed takes
    /// them back first.
    ///
    /// Each edge unconditionally writes a new edge-store version and CSR
    /// entry (same no-op-free semantics as [`CoreLoop::execute_edge_put`]),
    /// so a successful batch always reports exactly `edges.len()` affected.
    pub(in crate::data::executor) fn execute_edge_put_batch(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        edges: &[nodedb_physical::physical_plan::BatchEdge],
    ) -> Response {
        debug!(core = self.core_id, count = edges.len(), "edge put batch");
        let database_id = task.request.database_id.as_u64();
        // Every endpoint carries the surrogate its coordinator bound. One
        // unbound endpoint refuses the batch before any edge is written.
        if let Some(refusal) = edges.iter().find_map(|edge| {
            [edge.src_surrogate, edge.dst_surrogate]
                .into_iter()
                .find_map(|surrogate| {
                    crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                        "graph",
                        edge.collection.as_str(),
                        surrogate,
                    )
                })
        }) {
            return self.response_error(task, refusal);
        }
        if let Err(error) = check_batch_collections(task, edges) {
            return self.response_error(task, error);
        }
        // Each edge's version journals in one write-set part. One edge over
        // the row image limit or with an invalid edge ID refuses the batch
        // before any edge is written.
        for edge in edges {
            if let Err(refusal) =
                crate::data::executor::row_image_limit::check_edge_id(&edge.edge_id)
            {
                return self.response_error(task, refusal);
            }
        }
        if let Some(refusal) = edges.iter().find_map(|edge| {
            crate::data::executor::row_image_limit::check_edge(
                edge.collection.as_str(),
                &edge.src_id,
                &edge.label,
                &edge.dst_id,
                &edge.properties,
            )
            .err()
        }) {
            return self.response_error(task, refusal);
        }
        // Every endpoint is checked before any edge is written, so a dangling
        // refusal applies nothing. A decided ordinal marks committed versions
        // written again, which the dangling rule never refuses.
        if self.apply_scope.graph_system_from.is_none()
            && let Some(missing_node) = edges.iter().find_map(|edge| {
                [&edge.src_id, &edge.dst_id]
                    .into_iter()
                    .find(|node| {
                        self.is_node_deleted(database_id, tid, edge.collection.as_str(), node)
                    })
                    .cloned()
            })
        {
            return self.response_error(task, ErrorCode::RejectedDanglingEdge { missing_node });
        }
        // Each edge's version, at the ordinal decided here, journalled after
        // apply. An edge that fails after earlier ones landed takes every
        // landed edge back, so the batch writes all of its edges or none.
        let mut write_set: Vec<WriteSetEntry> = Vec::with_capacity(edges.len());
        let mut landed: Vec<EdgeWriteUndo> = Vec::with_capacity(edges.len());
        for edge in edges {
            let target = EdgeTarget {
                database_id,
                tid,
                collection: edge.collection.as_str(),
                src_id: &edge.src_id,
                label: &edge.label,
                dst_id: &edge.dst_id,
                edge_id: &edge.edge_id,
            };
            let csr_prior = self.capture_edge_csr(&target);
            let stamp = match self.graph_write_stamp() {
                Ok(stamp) => stamp,
                Err(e) => return self.refuse_edge_batch(task, landed, e.into()),
            };
            let ord = stamp.system_from;
            // An edge that names no `VALID_TIME` is valid for all time.
            let valid_from_ms = edge.valid_from_ms.unwrap_or(i64::MIN);
            let valid_until_ms = edge.valid_until_ms.unwrap_or(i64::MAX);
            if valid_until_ms <= valid_from_ms {
                let code = crate::Error::BadRequest {
                    detail: format!(
                        "edge ({})-[{}]->({}) valid time [{valid_from_ms}, \
                         {valid_until_ms}) is empty",
                        edge.src_id, edge.label, edge.dst_id
                    ),
                };
                return self.refuse_edge_batch(task, landed, code.into());
            }
            use crate::engine::graph::edge_store::EdgeRef;
            match self.edge_store.put_edge_version_recorded(
                EdgeRef::new(
                    task.request.database_id,
                    TenantId::new(tid),
                    edge.collection.as_str(),
                    &edge.src_id,
                    &edge.label,
                    &edge.dst_id,
                )
                .with_id(&edge.edge_id)
                .with_surrogates(edge.src_surrogate, edge.dst_surrogate),
                &edge.properties,
                stamp,
                valid_from_ms,
                valid_until_ms,
                owns_logical_edge_stats(task, &edge.src_id),
            ) {
                Ok(version) => {
                    self.historical_csr.note_version(
                        task.request.database_id,
                        TenantId::new(tid),
                        edge.collection.as_str(),
                        ord,
                    );
                    let current = version.current.clone();
                    // The CSR follows what the edge resolves to: a version a
                    // TRUNCATE hides leaves the edge as it was. A CSR refusal
                    // takes this version back out, then every edge before it.
                    if let Err(e) = self.mirror_edge_csr(
                        database_id,
                        tid,
                        (&edge.src_id, &edge.label, &edge.dst_id, &edge.edge_id),
                        edge.collection.as_str(),
                        current.as_deref(),
                    ) {
                        let reversed = self.reverse_edge_write(target.undo(version, csr_prior), e);
                        return self.refuse_edge_batch(task, landed, reversed);
                    }
                    write_set.push(WriteSetEntry::edge(EdgeImage::Put(
                        crate::wal::EdgePutRedo {
                            collection: edge.collection.to_string(),
                            src_id: edge.src_id.clone(),
                            label: edge.label.clone(),
                            dst_id: edge.dst_id.clone(),
                            edge_id: edge.edge_id.clone(),
                            properties: edge.properties.clone(),
                            src_surrogate: edge.src_surrogate.as_u32(),
                            dst_surrogate: edge.dst_surrogate.as_u32(),
                            system_from: Some(ord),
                            applied: (stamp.applied != ord).then_some(stamp.applied),
                            valid_from_ms: Some(valid_from_ms),
                            valid_until_ms: Some(valid_until_ms),
                        },
                    )));
                    let partition = self.csr_partition_mut(database_id, tid);
                    partition.set_node_surrogate(
                        edge.collection.as_str(),
                        &edge.src_id,
                        edge.src_surrogate,
                    );
                    partition.set_node_surrogate(
                        edge.collection.as_str(),
                        &edge.dst_id,
                        edge.dst_surrogate,
                    );
                    landed.push(target.undo(version, csr_prior));
                }
                Err(e) => return self.refuse_edge_batch(task, landed, e.into()),
            }
        }
        for edge in edges {
            if let Err(e) = self.note_edge_write(
                task,
                tid,
                edge.collection.as_str(),
                &edge.src_id,
                &edge.label,
                &edge.dst_id,
                &edge.edge_id,
            ) {
                return self.refuse_edge_batch(task, landed, e.into());
            }
        }
        // Every edge stands: the batch counts, marks and publishes them.
        if !edges.is_empty() {
            self.checkpoint_coordinator
                .mark_dirty("sparse", edges.len());
        }
        for edge in edges {
            self.count_edge_written(task, &edge.src_id);
            // CDC: `new_value` is the properties image the edge was applied with.
            self.emit_graph_edge_event(
                task,
                crate::data::executor::core_loop::event_emit::GraphEdgeEvent {
                    collection: edge.collection.as_str(),
                    src_id: &edge.src_id,
                    label: &edge.label,
                    dst_id: &edge.dst_id,
                    edge_id: &edge.edge_id,
                    src_surrogate: edge.src_surrogate,
                    dst_surrogate: edge.dst_surrogate,
                    op: crate::event::WriteOp::Insert,
                    properties: Some(&edge.properties),
                },
            );
        }
        let mut response = self.response_affected(task, edges.len() as u64);
        response.write_set = write_set;
        response
    }
}

#[cfg(test)]
#[path = "put_batch_tests.rs"]
mod tests;
