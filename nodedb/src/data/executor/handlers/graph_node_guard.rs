// SPDX-License-Identifier: BUSL-1.1

//! `NodeEdgeGuard` and `NodePresenceGuard`: the graph ops a document delete
//! uses to tombstone the edges of its collection on both homes.
//!
//! A CRDT document delete tombstones the edges of a node only when its
//! document is stored. The planner reads which documents are, and a
//! presence guard on the collection's vShard refuses the transaction when
//! one appeared or vanished since.
//!
//! A node delete's planner reads the node's incident edges and deletes each
//! one in the delete's transaction. The guard runs on the node's key home,
//! which holds every incident edge, and refuses the transaction when the
//! edges it finds differ from the ones the planner read.
//!
//! TRUNCATE of an edge-bearing collection is one Calvin transaction with a
//! `TruncateEdges` on every vShard. Each copy's resolve records a cut of the
//! collection at the transaction's ordinal (see `wal_replay_redo_graph_cut`).

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{BatchEdge, GraphOp, PhysicalPlan};

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::types::TenantId;

impl CoreLoop {
    /// Whether the live edges of `collection` incident on `node_id` are
    /// exactly `expected`.
    pub(in crate::data::executor) fn node_edge_guard_holds(
        &self,
        database_id: u64,
        tid: u64,
        collection: &str,
        node_id: &str,
        expected: &[BatchEdge],
    ) -> crate::Result<bool> {
        let live: BTreeSet<(String, String, String, String)> = self
            .edge_store
            .live_edges_of_node(database_id, TenantId::new(tid), collection, node_id)?
            .into_iter()
            .collect();
        let planned: BTreeSet<(String, String, String, String)> = expected
            .iter()
            .filter(|edge| edge.collection.as_str() == collection)
            .map(|edge| {
                (
                    edge.src_id.clone(),
                    edge.label.clone(),
                    edge.dst_id.clone(),
                    edge.edge_id.clone(),
                )
            })
            .collect();
        Ok(live == planned && planned.len() == expected.len())
    }

    /// Whether every node delete guard among `plans` holds on this core.
    /// A session COMMIT checks them against the state it commits on.
    pub(in crate::data::executor) fn node_edge_guards_hold(
        &self,
        task: &ExecutionTask,
        tid: u64,
        plans: &[PhysicalPlan],
    ) -> crate::Result<bool> {
        let database_id = task.request.database_id.as_u64();
        for plan in plans {
            if let PhysicalPlan::Graph(GraphOp::NodeEdgeGuard {
                collection,
                node_id,
                expected,
            }) = plan
                && !self.node_edge_guard_holds(
                    database_id,
                    tid,
                    collection.as_str(),
                    node_id,
                    expected,
                )?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Answer `Ok` when the guard holds, and `OllpRetryRequired` when the
    /// node's edges changed since the planner read them. Writes nothing.
    pub(in crate::data::executor) fn execute_node_edge_guard(
        &self,
        task: &ExecutionTask,
        tid: u64,
        collection: &str,
        node_id: &str,
        expected: &[BatchEdge],
    ) -> Response {
        match self.node_edge_guard_holds(
            task.request.database_id.as_u64(),
            tid,
            collection,
            node_id,
            expected,
        ) {
            Ok(true) => self.response_ok(task),
            Ok(false) => self.response_error(task, ErrorCode::OllpRetryRequired),
            Err(error) => self.response_error(task, error),
        }
    }

    /// The ids among `ids` that are stored CRDT documents of `collection`.
    fn stored_crdt_documents<'a>(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        ids: impl Iterator<Item = &'a String>,
    ) -> crate::Result<BTreeSet<String>> {
        let engine = self.get_crdt_engine(task.request.database_id, task.request.tenant_id)?;
        Ok(ids
            .filter(|id| engine.row_exists(collection, id))
            .cloned()
            .collect())
    }

    /// Whether every CRDT presence guard among `plans` holds on this core:
    /// exactly its `present` ids are stored. A session COMMIT checks them
    /// against the state it commits on.
    pub(in crate::data::executor) fn node_presence_guards_hold(
        &mut self,
        task: &ExecutionTask,
        plans: &[PhysicalPlan],
    ) -> crate::Result<bool> {
        for plan in plans {
            if let PhysicalPlan::Graph(GraphOp::NodePresenceGuard {
                collection,
                present,
                absent,
                ..
            }) = plan
                && !self.presence_holds(task, collection.as_str(), present, absent)?
            {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn presence_holds(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        present: &[String],
        absent: &[String],
    ) -> crate::Result<bool> {
        let stored =
            self.stored_crdt_documents(task, collection, present.iter().chain(absent.iter()))?;
        let claimed: BTreeSet<String> = present.iter().cloned().collect();
        Ok(stored == claimed)
    }

    /// Answer `Ok` when the presence guard holds, and `OllpRetryRequired`
    /// when a document appeared or vanished since the planner read them.
    /// Writes nothing.
    pub(in crate::data::executor) fn execute_node_presence_guard(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        present: &[String],
        absent: &[String],
    ) -> Response {
        match self.presence_holds(task, collection, present, absent) {
            Ok(true) => self.response_ok(task),
            Ok(false) => self.response_error(task, ErrorCode::OllpRetryRequired),
            Err(error) => self.response_error(task, error),
        }
    }

    /// The planner's read before a presence guard: the stored ids among
    /// `ids`, as a msgpack array of strings.
    pub(in crate::data::executor) fn execute_node_presence_read(
        &mut self,
        task: &ExecutionTask,
        collection: &str,
        ids: &[String],
    ) -> Response {
        let stored = match self.stored_crdt_documents(task, collection, ids.iter()) {
            Ok(stored) => stored,
            Err(error) => return self.response_error(task, error),
        };
        let stored: Vec<String> = stored.into_iter().collect();
        match zerompk::to_msgpack_vec(&stored) {
            Ok(payload) => self.response_with_payload(task, payload),
            Err(e) => self.response_error(
                task,
                crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!("node presence read: {e}"),
                },
            ),
        }
    }
}

#[cfg(test)]
#[path = "graph_node_guard_tests.rs"]
mod tests;
