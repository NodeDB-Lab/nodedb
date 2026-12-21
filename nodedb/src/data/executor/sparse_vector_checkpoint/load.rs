// SPDX-License-Identifier: BUSL-1.1

//! The sparse-vector checkpoint load path: decode the published generation
//! whole, install its indexes, and restore the LSN they are durable through.

use std::collections::HashMap;

use nodedb_types::DatabaseId;
use tracing::info;

use super::manifest::read_sparse_vector_manifest_at;
use super::paths::{sparse_vector_ckpt_dir, sparse_vector_ckpt_gen_dir, sparse_vector_map_key};
use crate::data::executor::checkpoint_decode_error::CheckpointDecodeError;
use crate::data::executor::checkpoint_key::{is_keyed_checkpoint_path, read_keyed_checkpoint};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::vector::sparse::SparseInvertedIndex;
use crate::types::{Lsn, TenantId};

/// A decoded generation: every index it holds, keyed exactly as
/// `CoreLoop::sparse_vector_indexes` keys them.
type DecodedSparseVectorGeneration =
    HashMap<(DatabaseId, TenantId, String, String), SparseInvertedIndex>;

impl CoreLoop {
    /// Load the sparse-vector checkpoint from disk on startup, BEFORE WAL
    /// replay.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/sparse-vector-ckpt/core-{core_id}/`), so no core-ownership
    /// filter on the filename is needed — a core only ever sees its own indexes.
    ///
    /// The restored generation's LSN becomes `sparse_vector_durable_lsn`, so a
    /// flush that fails before the first successful checkpoint of this process
    /// clamps to what the PREVIOUS process actually made durable instead of
    /// pinning WAL truncation at zero. Its replay stamp becomes the
    /// sparse-vector replay floor: restart replay skips exactly the records
    /// the restored indexes hold.
    ///
    /// # Fail-stop on corruption
    ///
    /// A sparse-vector checkpoint is a non-WAL home of its indexes once the WAL
    /// below its LSN has been truncated, so a checkpoint that exists but cannot
    /// be read or decoded is unrecoverable data loss. This returns `Err` in
    /// that case instead of skipping it, and the boot sequence refuses to
    /// bring the core up. An absent checkpoint directory is not an error — WAL
    /// replay reconstructs everything.
    pub fn load_sparse_vector_checkpoints(&mut self) -> crate::Result<()> {
        let ckpt_dir = sparse_vector_ckpt_dir(&self.data_dir, self.core_id);
        if !ckpt_dir.exists() {
            return Ok(());
        }
        let Some(manifest) = read_sparse_vector_manifest_at(&ckpt_dir, self.core_id)? else {
            return Ok(());
        };
        let gen_dir = sparse_vector_ckpt_gen_dir(&ckpt_dir, manifest.generation);

        // Decode the WHOLE generation before installing any of it. The manifest
        // promises a complete set at one LSN; installing a subset and then
        // claiming that LSN as this engine's durable point would authorise
        // truncating the WAL records of the indexes that failed to decode.
        // Either way the failure must abort boot rather than restore nothing
        // silently — the WAL below this LSN may already be gone.
        let decoded = self.decode_sparse_vector_generation(&gen_dir)?;

        let indexes = decoded.len();
        let mut docs = 0usize;
        for (key, index) in decoded {
            docs += index.doc_count();
            self.sparse_vector_indexes.insert(key, index);
        }

        // Claimed only once every index is in: this LSN is what a failed flush
        // clamps truncation to, so claiming it over a half-restored generation
        // would authorise deleting the records that would have completed it.
        self.floors.sparse_vector_durable_lsn = Lsn::new(manifest.replay.prefix);
        let replay_prefix = manifest.replay.prefix;
        let applied_ranges = manifest.replay.applied_above.len();
        self.floors.replay_floors.sparse_vector.set(manifest.replay);

        info!(
            core = self.core_id,
            generation = manifest.generation,
            indexes,
            docs,
            replay_prefix,
            applied_ranges,
            "sparse vector checkpoint restored"
        );
        Ok(())
    }

    /// Read and decode every index file in a generation.
    ///
    /// `Err` if any file in the directory is unreadable or undecodable — the
    /// caller then restores nothing.
    fn decode_sparse_vector_generation(
        &self,
        gen_dir: &std::path::Path,
    ) -> Result<DecodedSparseVectorGeneration, CheckpointDecodeError> {
        let entries =
            std::fs::read_dir(gen_dir).map_err(|source| CheckpointDecodeError::ScanDir {
                dir: gen_dir.to_path_buf(),
                source,
            })?;

        let mut decoded = DecodedSparseVectorGeneration::new();
        for entry in entries {
            let entry = entry.map_err(|source| CheckpointDecodeError::DirEntry { source })?;
            let path = entry.path();
            if !is_keyed_checkpoint_path(&path) {
                continue;
            }
            let (stored, bytes) = read_keyed_checkpoint(&path)?;
            let key =
                sparse_vector_map_key(&stored).ok_or_else(|| CheckpointDecodeError::KeyShape {
                    path: path.clone(),
                    stored: stored.to_string(),
                    expected: "sparse-vector",
                })?;
            let index = SparseInvertedIndex::from_checkpoint(&bytes)
                .ok_or_else(|| CheckpointDecodeError::UndecodableIndex { path: path.clone() })?;
            decoded.insert(key, index);
        }
        Ok(decoded)
    }
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
