// SPDX-License-Identifier: BUSL-1.1

//! Physical capture of one core's durable state.
//!
//! Capture forces a full checkpoint first, then reads every file the core's
//! engines own. It runs on the core's own thread, so nothing applies between
//! the checkpoint and the last file read.
//!
//! Per component:
//!
//! - Sparse and graph redb stores: a whole-file image under a held write
//!   transaction. redb has no immutable segments, and a logical dump
//!   needs every table's types. The sparse store also holds full-text
//!   postings, column statistics, and hash-chain heads, so those come with it.
//! - KV, sparse vector, columnar, vector, CRDT, and spatial: the MANIFEST and
//!   the one generation directory it names. A checkpoint publishes a new
//!   generation and commits it with one atomic MANIFEST write, so published
//!   files never change in place. Superseded generations are left behind.
//! - Sync gate and graph labels: the single STATE file each publishes.
//! - Array: each array's manifest and the segments it names. The forced flush
//!   moves every memtable into tile segments, and a written segment never
//!   changes.
//! - Timeseries: the registered, undeleted partitions of the collections this
//!   core owns. The forced flush moves every memtable into partitions, and a
//!   partition is committed by its `partition.meta` and never changes.
//!
//! HNSW indexes are captured, not rebuilt: a vector inserted without a
//! document has no other source to rebuild from. The CSR adjacency is not
//! captured: `CoreLoop::open` rebuilds it from the graph edge store, and that
//! rebuild is deterministic.

use tracing::{info, warn};

use super::layout;
use super::live_files::GENERATION_COMPONENTS;
use crate::bridge::envelope::{ErrorCode, Response};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;
use crate::data::snapshot::{CoreSnapshot, SnapshotComponent, SnapshotFile};
use crate::storage::snapshot_files::{read_redb_image, rel_path_string};

impl CoreLoop {
    /// Answer `CreateSnapshot` with this core's encoded [`CoreSnapshot`].
    pub(in crate::data::executor) fn execute_create_snapshot(
        &mut self,
        task: &ExecutionTask,
    ) -> Response {
        let encoded = self
            .capture_core_snapshot()
            .and_then(|snapshot| snapshot.to_bytes().map(|bytes| (snapshot, bytes)));
        match encoded {
            Ok((snapshot, bytes)) => {
                info!(
                    core = self.core_id,
                    replay_floor = snapshot.replay_floor(),
                    applied_high_lsn = snapshot.applied_high_lsn(),
                    files = snapshot.files.len(),
                    size_bytes = bytes.len(),
                    "core snapshot captured"
                );
                self.response_with_payload(task, bytes)
            }
            Err(e) => {
                warn!(core = self.core_id, error = %e, "core snapshot capture failed");
                self.response_error(task, ErrorCode::from(e))
            }
        }
    }

    /// Checkpoint every engine, then read every file this core's engines own.
    ///
    /// Fails when any engine flush fails: the capture then misses the
    /// state that flush left in memory.
    pub(in crate::data::executor) fn capture_core_snapshot(
        &mut self,
    ) -> crate::Result<CoreSnapshot> {
        let checkpoint_lsn = self.checkpoint_engines();
        let stamp = self.floors.applied_prefix.stamp()?;
        if checkpoint_lsn < stamp.prefix {
            return Err(crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!(
                    "core {} checkpoint is durable only through lsn {checkpoint_lsn}, below \
                     its floor {}: an engine flush failed, so a capture would miss its state. \
                     The failed flush is logged by the checkpoint; retry once it succeeds",
                    self.core_id, stamp.prefix
                ),
            });
        }

        let mut files = vec![
            self.redb_file(SnapshotComponent::Sparse, self.sparse.db())?,
            self.redb_file(SnapshotComponent::Graph, self.edge_store.db())?,
        ];
        let mut dirs = Vec::new();
        for component in GENERATION_COMPONENTS {
            self.collect_live_generation(component, &mut files, &mut dirs)?;
        }
        self.collect_state_files(&mut files)?;
        self.collect_live_arrays(&mut files)?;
        self.collect_owned_timeseries(&mut files)?;
        self.collect_owned_cagg_images(&mut files)?;

        Ok(CoreSnapshot { stamp, files, dirs })
    }

    fn redb_file(
        &self,
        component: SnapshotComponent,
        db: &redb::Database,
    ) -> crate::Result<SnapshotFile> {
        let rel = layout::component_root(component, self.core_id);
        Ok(SnapshotFile {
            component,
            path: rel_path_string(&rel)?,
            bytes: read_redb_image(db, &self.data_dir.join(&rel))?,
        })
    }
}

#[cfg(test)]
#[path = "capture_tests.rs"]
mod tests;
