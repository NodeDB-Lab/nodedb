// SPDX-License-Identifier: BUSL-1.1

//! GraphPath and GraphSubgraph handlers for `CoreLoop`.

use nodedb_types::diagnostic::DiagnosticLayer;
use tracing::{debug, warn};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::engine::graph::csr::CsrIndex;
use nodedb_physical::physical_plan::GraphReadScope;

/// Bundled arguments for [`CoreLoop::execute_graph_path`].
pub(in crate::data::executor) struct GraphPathParams<'a> {
    pub tid: u64,
    pub src: &'a str,
    pub dst: &'a str,
    /// Empty keeps every edge. Otherwise an edge with any listed label.
    pub edge_labels: &'a [String],
    pub max_depth: usize,
    /// The walk's visit cap ([`CoreLoop::walk_visit_cap`]).
    pub max_visited: usize,
    pub frontier_bitmap: Option<&'a nodedb_types::SurrogateBitmap>,
    /// The collection a historical read walks. A live read walks every
    /// collection's edges.
    pub collection: Option<&'a str>,
    /// The bitemporal cut the path is searched at.
    pub scope: &'a GraphReadScope,
}

/// Bundled arguments for [`CoreLoop::execute_graph_subgraph`].
pub(in crate::data::executor) struct GraphSubgraphParams<'a> {
    pub tid: u64,
    pub start_nodes: &'a [String],
    /// Empty keeps every edge. Otherwise an edge with any listed label.
    pub edge_labels: &'a [String],
    pub depth: usize,
    /// The walk's visit cap ([`CoreLoop::walk_visit_cap`]).
    pub max_visited: usize,
    /// The collection a historical read walks. A live read walks every
    /// collection's edges.
    pub collection: Option<&'a str>,
    /// The bitemporal cut the subgraph is read at.
    pub scope: &'a GraphReadScope,
}

impl CoreLoop {
    pub(in crate::data::executor) fn execute_graph_path(
        &self,
        task: &ExecutionTask,
        params: GraphPathParams<'_>,
    ) -> Response {
        let GraphPathParams {
            tid,
            src,
            dst,
            edge_labels,
            max_depth,
            max_visited,
            frontier_bitmap,
            collection,
            scope,
        } = params;
        let max_depth =
            max_depth.min(crate::engine::graph::traversal_options::MAX_GRAPH_TRAVERSAL_DEPTH);
        debug!(core = self.core_id, tid, %src, %dst, ?edge_labels, max_depth, "graph path");
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        let database_id = task.request.database_id.as_u64();
        // Read-your-own-writes: fold this transaction's staged edges/tombstones
        // into the bidirectional search, including a path that must pass
        // through a node reachable only via a staged edge.
        let delta = match self.live_overlay_delta(task, tid, scope) {
            Ok(delta) => delta,
            Err(e) => return self.response_error(task, e),
        };
        let csr = match self.csr_view(database_id, tid, collection, scope) {
            Ok(csr) => csr,
            Err(e) => return self.response_error(task, e),
        };
        let label_filter: Vec<&str> = edge_labels.iter().map(String::as_str).collect();
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        // A tenant with no CSR partition still searches its staged edges.
        let path = CsrIndex::shortest_path_on(
            csr,
            crate::engine::graph::csr::ShortestPathParams {
                src,
                dst,
                label_filter: &label_filter,
                max_depth,
                max_visited,
                frontier_bitmap,
            },
            delta.as_ref(),
        );
        match path {
            Some(path) => {
                if let Some(ref m) = self.metrics {
                    m.record_graph_traversal();
                }
                match crate::data::executor::response_codec::encode(&path) {
                    Ok(payload) => self.response_with_payload(task, payload),
                    Err(e) => {
                        warn!(core = self.core_id, layer = DiagnosticLayer::WireShape.as_str(), error = %e, "graph path serialization failed");
                        self.response_error(task, ErrorCode::from(e))
                    }
                }
            }
            None => self.response_error(task, ErrorCode::NotFound),
        }
    }

    pub(in crate::data::executor) fn execute_graph_subgraph(
        &self,
        task: &ExecutionTask,
        params: GraphSubgraphParams<'_>,
    ) -> Response {
        let GraphSubgraphParams {
            tid,
            start_nodes,
            edge_labels,
            depth,
            max_visited,
            collection,
            scope,
        } = params;
        debug!(
            core = self.core_id,
            tid,
            ?start_nodes,
            ?edge_labels,
            depth,
            "graph subgraph"
        );
        let database_id = task.request.database_id.as_u64();
        let deadline = crate::data::executor::deadline::DeadlineCheck::for_task(task);
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        let depth = depth.min(crate::engine::graph::traversal_options::MAX_GRAPH_TRAVERSAL_DEPTH);
        let refs: Vec<&str> = start_nodes.iter().map(String::as_str).collect();
        // A subgraph plan is the out-edge closure of its start nodes.
        let direction = crate::engine::graph::edge_store::Direction::Out;
        // Read-your-own-writes: fold this transaction's staged edges/tombstones
        // into the materialized subgraph, including through staged-only nodes.
        let delta = match self.live_overlay_delta(task, tid, scope) {
            Ok(delta) => delta,
            Err(e) => return self.response_error(task, e),
        };
        let csr = match self.csr_view(database_id, tid, collection, scope) {
            Ok(csr) => csr,
            Err(e) => return self.response_error(task, e),
        };
        let labels: Vec<&str> = edge_labels.iter().map(String::as_str).collect();
        if deadline.expired_now() {
            return self.response_error(task, deadline.error_code());
        }
        // A tenant with no CSR partition still walks its staged edges.
        let edges: Vec<(String, String, String, String)> = CsrIndex::subgraph_with_ids_on(
            csr,
            &refs,
            &labels,
            direction,
            depth,
            max_visited,
            delta.as_ref(),
        );
        let result: Vec<_> = edges
            .iter()
            .map(
                |(s, l, d, eid)| crate::data::executor::response_codec::SubgraphEdge {
                    src: s.as_str(),
                    label: l.as_str(),
                    dst: d.as_str(),
                    id: (!eid.is_empty()).then_some(eid.as_str()),
                },
            )
            .collect();
        if let Some(ref m) = self.metrics {
            m.record_graph_traversal();
        }
        match crate::data::executor::response_codec::encode(&result) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => {
                warn!(core = self.core_id, layer = DiagnosticLayer::WireShape.as_str(), error = %e, "graph subgraph serialization failed");
                self.response_error(task, ErrorCode::from(e))
            }
        }
    }

    /// The transaction's staged edge writes as a walk delta, for a live read
    /// and a transaction snapshot read. A historical read sees committed
    /// versions only, so it gets none. Read-your-own-writes refreshes the
    /// overlay lease (see the overlay reaper).
    pub(in crate::data::executor) fn live_overlay_delta(
        &self,
        task: &ExecutionTask,
        tid: u64,
        scope: &GraphReadScope,
    ) -> crate::Result<Option<crate::engine::graph::csr::GraphOverlayDelta>> {
        if !scope.merges_txn_overlay() {
            return Ok(None);
        }
        let Some(txn_id) = task.request.txn_id else {
            return Ok(None);
        };
        self.touch_overlay(txn_id);
        self.graph_txn_overlays
            .get(&txn_id)
            .map(|ov| {
                super::graph_txn_merge::build_graph_overlay_delta(
                    ov,
                    task.request.database_id,
                    crate::types::TenantId::new(tid),
                )
            })
            .transpose()
    }
}
