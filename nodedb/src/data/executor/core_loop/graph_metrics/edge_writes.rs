// SPDX-License-Identifier: BUSL-1.1

//! The graph edge write counters a core reports.
//!
//! An edge write reaches the edge handlers three ways:
//!
//! * A live autocommit write, through the graph dispatch. It counts at once.
//! * A committed transaction's install, through the graph replay arm with a
//!   committed-redo apply open. The install pass holds its counts on the
//!   apply scope. They publish once the record settled, so a rolled-back
//!   install counts nothing.
//! * Restart replay, through the same arm with no apply open. It re-applies
//!   writes an earlier process counted, so it counts nothing.
//!
//! A dual-homed edge is applied on both endpoint homes. Only the source
//! home counts it, the same rule the persistent graph stats follow.

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::graph::graph_edge_write::owns_logical_edge_stats;
use crate::data::executor::handlers::transaction::redo_apply::RedoApplyPass;
use crate::data::executor::task::ExecutionTask;

/// Edge writes counted but not yet published to the system metrics.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(in crate::data::executor) struct EdgeWriteTally {
    /// Edge versions a put wrote.
    pub written: u64,
    /// Live edges a delete removed.
    pub deleted: u64,
}

impl EdgeWriteTally {
    fn add(&mut self, other: EdgeWriteTally) {
        self.written = self.written.saturating_add(other.written);
        self.deleted = self.deleted.saturating_add(other.deleted);
    }
}

impl CoreLoop {
    /// Count one edge version a put of `src_id`'s edge wrote.
    pub(in crate::data::executor) fn count_edge_written(
        &mut self,
        task: &ExecutionTask,
        src_id: &str,
    ) {
        self.count_edge_write(
            task,
            src_id,
            EdgeWriteTally {
                written: 1,
                deleted: 0,
            },
        );
    }

    /// Count one live edge a delete of `src_id`'s edge removed.
    pub(in crate::data::executor) fn count_edge_removed(
        &mut self,
        task: &ExecutionTask,
        src_id: &str,
    ) {
        self.count_edge_write(
            task,
            src_id,
            EdgeWriteTally {
                written: 0,
                deleted: 1,
            },
        );
    }

    fn count_edge_write(&mut self, task: &ExecutionTask, src_id: &str, tally: EdgeWriteTally) {
        if !owns_logical_edge_stats(task, src_id) {
            return;
        }
        // The validate pass writes nothing, so only the install pass reaches
        // a handler. Its counts wait for the record to settle.
        if let Some(scope) = self.redo_apply.scope.as_mut() {
            if scope.pass == RedoApplyPass::Install {
                scope.edge_writes.add(tally);
            }
            return;
        }
        // A decided ordinal with no committed-redo apply open is restart
        // replay: the write it applies again was counted when it ran.
        if self.apply_scope.graph_system_from.is_some() {
            return;
        }
        self.publish_edge_writes(tally);
    }

    /// Add `tally` to the system metrics. A committed-redo install calls
    /// this once its record settled.
    pub(in crate::data::executor) fn publish_edge_writes(&self, tally: EdgeWriteTally) {
        let Some(metrics) = &self.metrics else {
            return;
        };
        if tally.written > 0 {
            metrics.record_graph_edges_written(tally.written);
        }
        if tally.deleted > 0 {
            metrics.record_graph_edges_deleted(tally.deleted);
        }
    }
}

#[cfg(test)]
#[path = "edge_writes_tests.rs"]
mod tests;
