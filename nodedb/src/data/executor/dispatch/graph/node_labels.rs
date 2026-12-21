// SPDX-License-Identifier: BUSL-1.1

//! Node-label set and removal on a graph partition.
//!
//! The CSR keeps the labels of a node as one `u64` bitset. Each distinct
//! node-label name in a partition owns one bit, so a partition holds at most
//! [`NODE_LABEL_LIMIT`] distinct node labels. A set that needs a label past
//! that limit is refused whole, and nothing of it stays applied.
//!
//! Every applied op also writes a node-label version: the node's whole label
//! set at the op's system-time ordinal, which a graph read `AS OF` a system
//! time reads labels from.

use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::graph_label_apply::LabelOpKind;
use crate::data::executor::task::ExecutionTask;
use crate::wal::NodeLabelRedo;

/// The most distinct node labels one graph partition holds: one bit each in
/// the `u64` label bitset of the CSR.
pub const NODE_LABEL_LIMIT: usize = u64::BITS as usize;

impl CoreLoop {
    /// Run a `SetNodeLabels` op and emit its CDC event.
    pub(in crate::data::executor::dispatch) fn dispatch_set_node_labels(
        &mut self,
        task: &ExecutionTask,
        database_id: u64,
        tid: u64,
        node_id: &str,
        labels: &[String],
    ) -> Response {
        let op = NodeLabelRedo::live(node_id, labels);
        if let Err(code) = self.apply_live_label_op(task, database_id, tid, &op, LabelOpKind::Set) {
            return self.response_error(task, code);
        }
        // CDC: a node-label set is an Insert on the nameable node-label
        // stream, with the labels as `new_value`.
        self.emit_graph_label_event(task, node_id, labels, crate::event::WriteOp::Insert);
        // A set interns the node when it is new, so it touches exactly one node.
        self.response_affected(task, 1)
    }

    /// Run a `RemoveNodeLabels` op and emit its CDC event.
    pub(in crate::data::executor::dispatch) fn dispatch_remove_node_labels(
        &mut self,
        task: &ExecutionTask,
        database_id: u64,
        tid: u64,
        node_id: &str,
        labels: &[String],
    ) -> Response {
        // Read before the removals: `remove_node_label` does not report
        // whether the node exists.
        let existed = self
            .csr_partition(database_id, tid)
            .is_some_and(|p| p.contains_node(node_id));
        let op = NodeLabelRedo::live(node_id, labels);
        if let Err(code) =
            self.apply_live_label_op(task, database_id, tid, &op, LabelOpKind::Remove)
        {
            return self.response_error(task, code);
        }
        // CDC: a node-label removal is a Delete on the nameable node-label
        // stream, with the removed labels as `old_value`.
        self.emit_graph_label_event(task, node_id, labels, crate::event::WriteOp::Delete);
        self.response_affected(task, u64::from(existed))
    }

    /// Apply `op` and write its label version for the WAL record `task`
    /// carries. A version that does not write takes the op back, and the
    /// answer is the version error.
    fn apply_live_label_op(
        &mut self,
        task: &ExecutionTask,
        database_id: u64,
        tid: u64,
        op: &NodeLabelRedo,
        kind: LabelOpKind,
    ) -> Result<(), ErrorCode> {
        let lsn = task.wal_lsn().map(|lsn| lsn.as_u64());
        let applied = self.apply_label_op(database_id, tid, op, kind, lsn)?;
        let Some(version) = applied.version else {
            return Ok(());
        };
        if let Err(error) = self
            .edge_store
            .put_node_label_versions(std::slice::from_ref(&version), lsn)
        {
            self.rollback_undo_log(database_id, tid, vec![applied.undo])
                .map_err(ErrorCode::from)?;
            return Err(ErrorCode::from(error));
        }
        Ok(())
    }

    /// Set every label of `labels` on `node_id`, or none of them.
    ///
    /// A label the node already carries is a no-op. A label that needs a bit
    /// past [`NODE_LABEL_LIMIT`] refuses the whole set with
    /// `ErrorCode::NodeLabelLimit`. The labels already set, the label names
    /// interned and the node interned by this call are then rolled back. A
    /// rollback that fails answers `ErrorCode::RollbackFailed`.
    pub(in crate::data::executor) fn set_node_labels(
        &mut self,
        database_id: u64,
        tid: u64,
        node_id: &str,
        labels: &[String],
    ) -> Result<(), ErrorCode> {
        // The partition reports the limit from `add_node_label`, part way
        // through the set. So the prior state is captured first, and a
        // refused set restores it.
        let undo = self.capture_node_labels_undo(database_id, tid, node_id, labels);
        for label in labels {
            let refusal = match self
                .csr_partition_mut(database_id, tid)
                .add_node_label(node_id, label)
            {
                // `true` also covers a label the node already carries.
                Ok(true) => continue,
                // `false` means only one thing: the label is not interned and
                // every bit of the bitset is taken.
                Ok(false) => ErrorCode::NodeLabelLimit {
                    node: node_id.to_string(),
                    label: label.clone(),
                    limit: NODE_LABEL_LIMIT,
                },
                Err(e) => ErrorCode::from(crate::Error::from(e)),
            };
            self.rollback_undo_log(database_id, tid, vec![undo])
                .map_err(ErrorCode::from)?;
            return Err(refusal);
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "node_labels_tests.rs"]
mod tests;
