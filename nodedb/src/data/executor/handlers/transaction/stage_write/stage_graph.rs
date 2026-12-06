// SPDX-License-Identifier: BUSL-1.1

//! Statement-time staging for the six stageable graph writes: `EdgePut`,
//! `EdgeDelete`, `EdgePutBatch`, `EdgeDeleteBatch`, `SetNodeLabels`,
//! `RemoveNodeLabels`. These stage into a dedicated [`GraphTxnOverlay`]
//! rather than the shared surrogate-keyed `TxnOverlay`, purely as in-memory
//! read-your-own-writes plumbing for Neighbors/Hop — commit durable replay
//! still runs the buffered `GraphOp` plan through the real handlers.
//!
//! Each staged edge and node-label delta is also tagged in the value overlay
//! (`TxnOverlay::note_row`), so a trigger body's graph write commits under
//! `Trigger` per row.

use nodedb_physical::physical_plan::{BatchEdge, GraphOp};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::transaction::overlay::{GraphCollKey, GraphTxnOverlay};
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};
use nodedb_types::RowIdentity;

/// Sentinel collection key node-label deltas are staged under, since
/// `SetNodeLabels`/`RemoveNodeLabels` operate tenant-wide with no collection
/// argument. The leading NUL makes it un-nameable by any CDC subscriber; the
/// nameable twin is [`crate::event::graph_cdc::GRAPH_LABEL_STREAM`].
pub(in crate::data::executor) const GRAPH_LABEL_COLL_KEY: &str = "\0__graph_node_labels__";

/// The refusal of an edge write with an endpoint under `Surrogate::ZERO`, as
/// the autocommit handlers refuse it. One unbound endpoint refuses a whole
/// batch before any edge stages. Node-label writes carry no surrogate.
fn unbound_edge_refusal(op: &GraphOp) -> Option<crate::bridge::envelope::ErrorCode> {
    let refuse = |collection: &str, src: nodedb_types::Surrogate, dst: nodedb_types::Surrogate| {
        [src, dst].into_iter().find_map(|surrogate| {
            crate::data::executor::handlers::unbound_surrogate::refuse_unbound(
                "graph", collection, surrogate,
            )
        })
    };
    match op {
        GraphOp::EdgePut {
            collection,
            src_surrogate,
            dst_surrogate,
            ..
        }
        | GraphOp::EdgeDelete {
            collection,
            src_surrogate,
            dst_surrogate,
            ..
        } => refuse(collection.as_str(), *src_surrogate, *dst_surrogate),
        GraphOp::EdgePutBatch { edges } | GraphOp::EdgeDeleteBatch { edges } => {
            edges.iter().find_map(|edge| {
                refuse(
                    edge.collection.as_str(),
                    edge.src_surrogate,
                    edge.dst_surrogate,
                )
            })
        }
        GraphOp::SetNodeLabels { .. }
        | GraphOp::RemoveNodeLabels { .. }
        | GraphOp::ResolveEdgeDelete(_)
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
        | GraphOp::NodeEdgeGuard { .. }
        | GraphOp::NodePresenceGuard { .. }
        | GraphOp::TruncateEdges { .. }
        | GraphOp::NodePresenceRead { .. } => None,
    }
}

impl CoreLoop {
    /// Route a staged `GraphOp` to its staging handler: an edge or label
    /// write, or a node delete's guard. Every other `GraphOp` answers that
    /// it is no point write.
    pub(in crate::data::executor) fn execute_stage_graph(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        op: &GraphOp,
    ) -> Response {
        if let Some(refusal) = unbound_edge_refusal(op) {
            return self.response_error(task, refusal);
        }
        match op {
            GraphOp::EdgePut {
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
            } => {
                if let Err(e) = crate::data::executor::row_image_limit::check_edge_id(edge_id) {
                    return self.response_error(task, e);
                }
                if let Err(e) = crate::data::executor::row_image_limit::check_edge(
                    collection.as_str(),
                    src_id,
                    label,
                    dst_id,
                    properties,
                ) {
                    return self.response_error(task, e);
                }
                let coll_key = graph_coll_key(task, tid, collection.as_str());
                let staged = self
                    .tag_staged_edge(txn_id, &coll_key, src_id, label, dst_id, edge_id)
                    .and_then(|()| {
                        self.graph_txn_overlay_mut(txn_id)
                            .stage_edge_put_bound_with_id(
                            coll_key,
                            (src_id, label, dst_id, edge_id),
                            (*src_surrogate, *dst_surrogate),
                            properties.clone(),
                            crate::data::executor::handlers::transaction::overlay::EdgeValidTime {
                                valid_from_ms: *valid_from_ms,
                                valid_until_ms: *valid_until_ms,
                            },
                        )
                    });
                match staged {
                    Ok(()) => self.stage_count_response(task, 1),
                    Err(e) => self.response_error(task, e),
                }
            }

            GraphOp::EdgeDelete {
                collection,
                src_id,
                label,
                dst_id,
                edge_id,
                ..
            } => {
                if let Err(e) = crate::data::executor::row_image_limit::check_edge_id(edge_id) {
                    return self.response_error(task, e);
                }
                let coll_key = graph_coll_key(task, tid, collection.as_str());
                match self.stage_one_edge_delete(
                    task,
                    tid,
                    txn_id,
                    coll_key,
                    (collection.as_str(), src_id, label, dst_id, edge_id),
                ) {
                    Ok(existed) => self.stage_count_response(task, usize::from(existed)),
                    Err(e) => self.response_error(task, e),
                }
            }

            GraphOp::EdgePutBatch { edges } => self.stage_edge_put_batch(task, tid, txn_id, edges),
            GraphOp::EdgeDeleteBatch { edges } => {
                self.stage_edge_delete_batch(task, tid, txn_id, edges)
            }

            GraphOp::SetNodeLabels { node_id, labels } => {
                let coll_key = graph_coll_key(task, tid, GRAPH_LABEL_COLL_KEY);
                if let Some(refusal) =
                    self.staged_label_limit_refusal(task, tid, txn_id, &coll_key, node_id, labels)
                {
                    return self.response_error(task, refusal);
                }
                let staged = self
                    .tag_staged_labels(txn_id, &coll_key, node_id)
                    .and_then(|()| {
                        self.graph_txn_overlay_mut(txn_id)
                            .stage_node_labels_set(coll_key, node_id, labels)
                    });
                // Replay always interns the node (`ensure_node`), so a set
                // touches exactly one node — same deterministic count as the
                // autocommit handler, never `labels.len()`.
                match staged {
                    Ok(()) => self.stage_count_response(task, 1),
                    Err(e) => self.response_error(task, e),
                }
            }

            GraphOp::RemoveNodeLabels { node_id, labels } => {
                let coll_key = graph_coll_key(task, tid, GRAPH_LABEL_COLL_KEY);
                match self.stage_labels_remove(task, tid, txn_id, coll_key, node_id, labels) {
                    Ok(existed) => self.stage_count_response(task, usize::from(existed)),
                    Err(e) => self.response_error(task, e),
                }
            }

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
            | GraphOp::NodePresenceRead { .. } => self.stage_not_point_write(task),

            // A TRUNCATE's edge share stages nothing: its resolve records a
            // cut of the collection at the transaction's ordinal.
            GraphOp::TruncateEdges { .. } => self.stage_count_response(task, 0),

            // A node delete's guard stages nothing: it checks that the
            // node's live edges are the ones the planner read. A Calvin
            // transaction stages it with its node lock held, after every
            // lower writer of an edge on the node flushed. A session COMMIT
            // checks it again against the state it commits on.
            GraphOp::NodeEdgeGuard {
                collection,
                node_id,
                expected,
            } => {
                let checked =
                    self.execute_node_edge_guard(task, tid, collection.as_str(), node_id, expected);
                if checked.status == crate::bridge::envelope::Status::Ok {
                    self.stage_count_response(task, 0)
                } else {
                    checked
                }
            }

            // A CRDT document delete's presence guard stages nothing: it
            // checks that the stored documents are the ones the planner
            // read. A Calvin transaction stages it with the key of every
            // document it names and the collection key held, after every
            // lower writer of those documents flushed. A session COMMIT
            // checks it again against the state it commits on.
            GraphOp::NodePresenceGuard {
                collection,
                present,
                absent,
                ..
            } => {
                let checked =
                    self.execute_node_presence_guard(task, collection.as_str(), present, absent);
                if checked.status == crate::bridge::envelope::Status::Ok {
                    self.stage_count_response(task, 0)
                } else {
                    checked
                }
            }
        }
    }

    fn stage_edge_put_batch(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        edges: &[BatchEdge],
    ) -> Response {
        for edge in edges {
            if let Err(e) = crate::data::executor::row_image_limit::check_edge_id(&edge.edge_id) {
                return self.response_error(task, e);
            }
        }
        // One edge over the row image limit refuses the batch before any edge
        // stages.
        if let Some(e) = edges.iter().find_map(|edge| {
            crate::data::executor::row_image_limit::check_edge(
                edge.collection.as_str(),
                &edge.src_id,
                &edge.label,
                &edge.dst_id,
                &edge.properties,
            )
            .err()
        }) {
            return self.response_error(task, e);
        }
        for edge in edges {
            let coll_key = graph_coll_key(task, tid, edge.collection.as_str());
            let staged = self
                .tag_staged_edge(
                    txn_id,
                    &coll_key,
                    &edge.src_id,
                    &edge.label,
                    &edge.dst_id,
                    &edge.edge_id,
                )
                .and_then(|()| {
                    let overlay: &mut GraphTxnOverlay = self.graph_txn_overlay_mut(txn_id);
                    overlay.stage_edge_put_bound_with_id(
                        coll_key,
                        (&edge.src_id, &edge.label, &edge.dst_id, &edge.edge_id),
                        (edge.src_surrogate, edge.dst_surrogate),
                        edge.properties.clone(),
                        crate::data::executor::handlers::transaction::overlay::EdgeValidTime {
                            valid_from_ms: edge.valid_from_ms,
                            valid_until_ms: edge.valid_until_ms,
                        },
                    )
                });
            if let Err(e) = staged {
                return self.response_error(task, e);
            }
        }
        self.stage_count_response(task, edges.len())
    }

    fn stage_edge_delete_batch(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        edges: &[BatchEdge],
    ) -> Response {
        for edge in edges {
            if let Err(e) = crate::data::executor::row_image_limit::check_edge_id(&edge.edge_id) {
                return self.response_error(task, e);
            }
        }
        let mut removed: usize = 0;
        for edge in edges {
            let coll_key = graph_coll_key(task, tid, edge.collection.as_str());
            match self.stage_one_edge_delete(
                task,
                tid,
                txn_id,
                coll_key,
                (
                    edge.collection.as_str(),
                    &edge.src_id,
                    &edge.label,
                    &edge.dst_id,
                    &edge.edge_id,
                ),
            ) {
                Ok(true) => removed += 1,
                Ok(false) => {}
                Err(e) => return self.response_error(task, e),
            }
        }
        self.stage_count_response(task, removed)
    }

    /// Stage one edge delete. Returns whether the edge existed: this
    /// transaction's own overlay wins when it has already touched the edge,
    /// otherwise the durable edge store answers, exactly like every other
    /// stage handler's real affected-count computation.
    fn stage_one_edge_delete(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        coll_key: GraphCollKey,
        (collection, src, label, dst, edge_id): (&str, &str, &str, &str, &str),
    ) -> crate::Result<bool> {
        self.tag_staged_edge(txn_id, &coll_key, src, label, dst, edge_id)?;
        let overlay: &mut GraphTxnOverlay = self.graph_txn_overlay_mut(txn_id);
        let staged_presence =
            overlay.staged_edge_presence_with_id(&coll_key, src, label, dst, edge_id)?;
        overlay.stage_edge_delete_with_id(coll_key, src, label, dst, edge_id)?;
        match staged_presence {
            Some(existed) => Ok(existed),
            None => Ok(self
                .edge_store
                .get_edge_with_id(
                    task.request.database_id.as_u64(),
                    TenantId::new(tid),
                    collection,
                    src,
                    label,
                    dst,
                    edge_id,
                )?
                .is_some()),
        }
    }

    /// Stage a node-label remove. Returns whether the node existed: it
    /// exists if this transaction already staged labels onto it (a pending
    /// `added` set means a staged `SetNodeLabels` will create it at replay),
    /// or if it already exists in the durable CSR partition.
    fn stage_labels_remove(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        coll_key: GraphCollKey,
        node_id: &str,
        labels: &[String],
    ) -> crate::Result<bool> {
        self.tag_staged_labels(txn_id, &coll_key, node_id)?;
        let overlay_created = self
            .graph_txn_overlay_mut(txn_id)
            .labels_delta(&coll_key, node_id)?
            .is_some_and(|delta| !delta.added.is_empty());
        let existed = overlay_created
            || self
                .csr_partition(task.request.database_id.as_u64(), tid)
                .is_some_and(|p| p.contains_node(node_id));
        self.graph_txn_overlay_mut(txn_id)
            .stage_node_labels_remove(coll_key, node_id, labels)?;
        Ok(existed)
    }

    /// Tag a staged edge for the transaction's row sources, before the
    /// graph overlay stages it. The edge's write event names it by its
    /// `(src, label, dst, edge_id)` row id in its collection.
    fn tag_staged_edge(
        &mut self,
        txn_id: TxnId,
        coll_key: &GraphCollKey,
        src: &str,
        label: &str,
        dst: &str,
        edge_id: &str,
    ) -> crate::Result<()> {
        let was_staged = match self.graph_txn_overlays.get(&txn_id) {
            Some(overlay) => overlay
                .staged_edge_presence_with_id(coll_key, src, label, dst, edge_id)?
                .is_some(),
            None => false,
        };
        let row = RowIdentity::from_user_key(crate::event::graph_cdc::edge_row_id_with_id(
            src, label, dst, edge_id,
        ));
        self.txn_overlay_mut(txn_id)
            .note_row(coll_key.clone(), row, was_staged)
    }

    /// Tag a staged node-label delta for the transaction's row sources,
    /// before the graph overlay stages it. The delta's write event names it
    /// by its node id on the label stream.
    fn tag_staged_labels(
        &mut self,
        txn_id: TxnId,
        coll_key: &GraphCollKey,
        node_id: &str,
    ) -> crate::Result<()> {
        let was_staged = match self.graph_txn_overlays.get(&txn_id) {
            Some(overlay) => overlay.labels_delta(coll_key, node_id)?.is_some(),
            None => false,
        };
        let (database_id, tenant_id, _) = coll_key;
        let stream_key = (
            *database_id,
            *tenant_id,
            crate::event::graph_cdc::GRAPH_LABEL_STREAM.to_string(),
        );
        self.txn_overlay_mut(txn_id).note_row(
            stream_key,
            RowIdentity::from_user_key(node_id),
            was_staged,
        )
    }
}

impl CoreLoop {
    /// The refusal of a staged label set that needs more distinct node
    /// labels than one partition holds, counting the partition's interned
    /// names, every label the transaction staged, and `labels`. The install
    /// cannot refuse the set then. Every replica stages at the same position
    /// over the same state, so every replica refuses alike.
    fn staged_label_limit_refusal(
        &self,
        task: &ExecutionTask,
        tid: u64,
        txn_id: TxnId,
        coll_key: &GraphCollKey,
        node_id: &str,
        labels: &[String],
    ) -> Option<ErrorCode> {
        use crate::data::executor::dispatch::graph::node_labels::NODE_LABEL_LIMIT;

        let partition = self.csr_partition(task.request.database_id.as_u64(), tid);
        let interned = partition.map_or(0, |p| p.node_label_name_count());
        let is_interned = |label: &str| partition.is_some_and(|p| p.has_node_label_name(label));
        let mut fresh: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
        if let Some(overlay) = self.graph_txn_overlays.get(&txn_id) {
            for item in overlay.staged_node_label_deltas_for_collection(coll_key) {
                let delta = match item {
                    Ok((_, delta)) => delta,
                    Err(e) => return Some(ErrorCode::from(e)),
                };
                fresh.extend(delta.added.into_iter().filter(|label| !is_interned(label)));
            }
        }
        for label in labels {
            if is_interned(label.as_str()) || !fresh.insert(label.clone()) {
                continue;
            }
            if interned + fresh.len() > NODE_LABEL_LIMIT {
                return Some(ErrorCode::NodeLabelLimit {
                    node: node_id.to_string(),
                    label: label.clone(),
                    limit: NODE_LABEL_LIMIT,
                });
            }
        }
        None
    }
}

fn graph_coll_key(task: &ExecutionTask, tid: u64, collection: &str) -> GraphCollKey {
    (
        task.request.database_id,
        TenantId::new(tid),
        collection.to_string(),
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use nodedb_bridge::buffer::RingBuffer;
    use nodedb_physical::physical_plan::PhysicalPlan;
    use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

    use super::*;
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
    use crate::data::executor::task::TaskState;
    use crate::event::EventSource;
    use crate::event::graph_cdc::{GRAPH_LABEL_STREAM, edge_row_id};
    use crate::types::{ReadConsistency, RequestId, TraceId, VShardId};

    fn make_core() -> (CoreLoop, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let (_request_tx, request_rx) = RingBuffer::channel::<BridgeRequest>(8);
        let (response_tx, _response_rx) = RingBuffer::channel::<BridgeResponse>(8);
        let core = CoreLoop::open(
            crate::data::executor::core_loop::CoreOpenParams::unencrypted(
                0,
                request_rx,
                response_tx,
                dir.path(),
                Arc::new(nodedb_types::OrdinalClock::new()),
                crate::data::executor::core_loop::test_governor(),
            ),
        )
        .expect("open CoreLoop");
        (core, dir)
    }

    fn stage_task(plan: &PhysicalPlan, source: EventSource, txn_id: TxnId) -> ExecutionTask {
        ExecutionTask {
            request: Request {
                request_id: RequestId::new(1),
                tenant_id: TenantId::new(1),
                database_id: DatabaseId::DEFAULT,
                vshard_id: VShardId::new(0),
                stream: crate::bridge::envelope::RequestStream::Internal,
                plan: plan.clone(),
                deadline: std::time::Instant::now() + std::time::Duration::from_secs(1),
                priority: Priority::Normal,
                trace_id: TraceId::ZERO,
                consistency: ReadConsistency::Strong,
                idempotency_key: None,
                event_source: source,
                user_roles: Vec::new(),
                user_id: None,
                statement_digest: None,
                txn_id: Some(txn_id),
                wal_lsn: None,
                resolved_now_ms: None,
                commit_hlc: None,
                system_ordinal: None,
                config_pins: None,
                admission: Admission::Exempt(ExemptReason::AlreadyOrdered),
            },
            state: TaskState::Running,
            wal_lsn: None,
            resolved_now_ms: None,
        }
    }

    fn stage(core: &mut CoreLoop, plan: PhysicalPlan, source: EventSource, txn_id: TxnId) {
        let task = stage_task(&plan, source, txn_id);
        let response = core.execute_stage_write(&task, 1, &plan);
        assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    }

    fn edge_put(dst: &str) -> PhysicalPlan {
        PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
            src_id: "a".into(),
            label: "KNOWS".into(),
            dst_id: dst.into(),
            edge_id: String::new(),
            properties: Vec::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        })
    }

    fn body_rows(core: &CoreLoop, txn_id: TxnId) -> Vec<(String, String)> {
        let mut rows = core
            .txn_overlays
            .get(&txn_id)
            .map(|overlay| {
                overlay
                    .body_writes(DatabaseId::DEFAULT, TenantId::new(1))
                    .rows
            })
            .unwrap_or_default();
        rows.sort();
        rows
    }

    /// A trigger body's edge commits as a `Trigger` row beside the client's
    /// edge in the same collection, and a body delete of the client's edge
    /// keeps it the client's.
    #[test]
    fn a_body_edge_is_tagged_beside_the_clients_edge() {
        let (mut core, _dir) = make_core();
        let txn = TxnId::new(7);
        stage(&mut core, edge_put("b"), EventSource::User, txn);
        stage(&mut core, edge_put("c"), EventSource::Trigger, txn);
        stage(
            &mut core,
            PhysicalPlan::Graph(GraphOp::EdgeDelete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
                src_id: "a".into(),
                label: "KNOWS".into(),
                dst_id: "b".into(),
                edge_id: String::new(),
                src_surrogate: Surrogate::new(1),
                dst_surrogate: Surrogate::new(2),
                rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            }),
            EventSource::Trigger,
            txn,
        );
        assert_eq!(
            body_rows(&core, txn),
            vec![("social".to_string(), edge_row_id("a", "KNOWS", "c"))]
        );
    }

    /// A trigger body's node-label delta commits as a `Trigger` row on the
    /// label stream beside the client's delta.
    #[test]
    fn a_body_node_label_is_tagged_beside_the_clients_label() {
        let (mut core, _dir) = make_core();
        let txn = TxnId::new(8);
        let set = |node: &str| {
            PhysicalPlan::Graph(GraphOp::SetNodeLabels {
                node_id: node.into(),
                labels: vec!["Person".into()],
            })
        };
        stage(&mut core, set("n1"), EventSource::User, txn);
        stage(&mut core, set("n2"), EventSource::Trigger, txn);
        assert_eq!(
            body_rows(&core, txn),
            vec![(GRAPH_LABEL_STREAM.to_string(), "n2".to_string())]
        );
    }

    /// A staged label set past the partition's distinct-label limit is
    /// refused at stage, counting the labels the transaction staged before.
    /// A set of interned labels still stages.
    #[test]
    fn a_staged_label_set_past_the_limit_is_refused() {
        use crate::data::executor::dispatch::graph::node_labels::NODE_LABEL_LIMIT;

        let (mut core, _dir) = make_core();
        let partition = core.csr_partition_mut(DatabaseId::DEFAULT.as_u64(), 1);
        for i in 0..NODE_LABEL_LIMIT - 1 {
            partition
                .add_node_label("filler", &format!("L{i}"))
                .expect("label filler");
        }
        let txn = TxnId::new(9);
        let set = |node: &str, label: &str| {
            PhysicalPlan::Graph(GraphOp::SetNodeLabels {
                node_id: node.into(),
                labels: vec![label.into()],
            })
        };
        stage(&mut core, set("n1", "Fresh"), EventSource::User, txn);
        stage(&mut core, set("n2", "L0"), EventSource::User, txn);
        let over = set("n3", "Over");
        let response =
            core.execute_stage_write(&stage_task(&over, EventSource::User, txn), 1, &over);
        assert_eq!(response.status, Status::Error);
        assert_eq!(
            response.error_code.as_deref(),
            Some(&ErrorCode::NodeLabelLimit {
                node: "n3".into(),
                label: "Over".into(),
                limit: NODE_LABEL_LIMIT,
            })
        );
    }
}
