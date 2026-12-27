// SPDX-License-Identifier: BUSL-1.1

//! The CSR graph node-label checkpoint load path: decode the published state
//! file whole and install every partition's labels before WAL replay applies
//! the records above it.

use tracing::{error, info, warn};

use super::format::{GRAPH_LABEL_CKPT_FORMAT_VERSION, GraphLabelCheckpointFile};
use super::paths::{graph_label_ckpt_dir, graph_label_ckpt_state_path};
use crate::data::executor::checkpoint_decode_error::{CheckpointDecodeError, checkpoint_exists};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

impl CoreLoop {
    /// Load the CSR node labels from disk on startup, BEFORE WAL replay.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/graph-label-ckpt/core-{core_id}/`) — a core owns only the
    /// partitions routed to its vShards.
    ///
    /// Must run after `CoreLoop::open`, which rebuilds the CSR's nodes and edges
    /// from the redb `EdgeStore`. It does not depend on that rebuild for
    /// correctness — `add_node_label` vivifies an unknown node exactly as the
    /// live handler and the WAL replay do, so a label on a never-edged node
    /// restores whether or not the rebuild produced the node — but running after
    /// it keeps the restore from interning nodes the rebuild would then re-add.
    ///
    /// Replay then applies the `GraphNodeLabelSet` / `GraphNodeLabelRemove`
    /// records the WAL holds above this state's durable LSN, in LSN order. A
    /// record at or below it is in this state already.
    pub fn load_graph_label_checkpoint(&mut self) -> crate::Result<()> {
        let ckpt_dir = graph_label_ckpt_dir(&self.data_dir, self.core_id);
        let path = graph_label_ckpt_state_path(&ckpt_dir);
        if !checkpoint_exists(&path)? {
            return Ok(());
        }

        // A present-but-corrupt checkpoint is fail-stop, not skip-and-replay:
        // the WAL below this generation's durable LSN may already be gone, so
        // silently restoring nothing here would boot with labels this build
        // can never recover.
        let bytes = nodedb_wal::segment::read_checkpoint_framed(&path).map_err(|source| {
            CheckpointDecodeError::ReadFile {
                path: path.clone(),
                source,
            }
        })?;
        let file = zerompk::from_msgpack::<GraphLabelCheckpointFile>(&bytes).map_err(|source| {
            CheckpointDecodeError::MsgpackDecode {
                path: path.clone(),
                source,
            }
        })?;
        if file.format_version != GRAPH_LABEL_CKPT_FORMAT_VERSION {
            return Err(CheckpointDecodeError::FormatVersion {
                path: path.clone(),
                found: file.format_version,
                expected: GRAPH_LABEL_CKPT_FORMAT_VERSION,
            }
            .into());
        }

        let partitions = file.partitions.len();
        let mut restored = 0usize;
        let mut failed = 0usize;
        // Read out before the loop: `csr_partition_mut` holds a mutable borrow
        // of `self` for as long as the partition is being installed.
        let core_id = self.core_id;
        for partition in file.partitions {
            let csr = self.csr_partition_mut(partition.database_id, partition.tenant_id);
            for (node, labels) in &partition.nodes {
                for label in labels {
                    // `add_node_label` vivifies the node when it has no edges,
                    // as the live `SetNodeLabels` handler does. `Ok(false)` is
                    // the distinct node-label limit: the label is not set, so
                    // it counts as a failed restore.
                    match csr.add_node_label(node, label) {
                        Ok(true) => restored += 1,
                        Ok(false) => {
                            warn!(
                                core = core_id,
                                %node,
                                %label,
                                "graph node-label checkpoint restore: label exceeds the \
                                 partition's distinct node-label limit"
                            );
                            failed += 1;
                        }
                        Err(e) => {
                            warn!(
                                core = core_id,
                                %node,
                                %label,
                                error = %e,
                                "graph node-label checkpoint restore: could not set label"
                            );
                            failed += 1;
                        }
                    }
                }
            }
        }

        // The durable LSN is what a LATER failed flush clamps truncation to, so
        // it may only be claimed over a state that is fully back. A partial
        // restore keeps it at zero: the labels that did install are still
        // installed, but this core stops authorising any truncation until it has
        // written a checkpoint of its own that succeeded end to end.
        // A partial install is NOT decode corruption: the file itself decoded
        // whole, and `add_node_label`'s per-call failure never claims the
        // durable LSN, so WAL replay above it still covers every label this
        // loop could not set. This stays a non-fatal, logged skip — only the
        // decode swallows above are fail-stop.
        if failed > 0 {
            error!(
                core = core_id,
                failed,
                restored,
                durable_through_lsn = file.durable_through_lsn,
                "graph node-label checkpoint restored only in part; NOT claiming its \
                 durable LSN, so WAL truncation stays pinned until a flush succeeds"
            );
            return Ok(());
        }
        self.floors.graph_label_durable_lsn = Lsn::new(file.durable_through_lsn);

        info!(
            core = core_id,
            partitions,
            labels = restored,
            durable_through_lsn = file.durable_through_lsn,
            "graph node-label checkpoint restored"
        );
        Ok(())
    }
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
