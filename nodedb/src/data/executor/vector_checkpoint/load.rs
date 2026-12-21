// SPDX-License-Identifier: BUSL-1.1

//! The vector checkpoint load path: decode the published generation whole,
//! install its indexes, and restore the LSN they are durable through.

use std::collections::HashMap;

use nodedb_types::DatabaseId;
use tracing::info;

use super::manifest::{read_vector_manifest_at, storage_err};
use super::paths::{vector_ckpt_dir, vector_ckpt_gen_dir, vector_map_key};
use crate::data::executor::checkpoint_decode_error::CheckpointDecodeError;
use crate::data::executor::checkpoint_key::{is_keyed_checkpoint_path, read_keyed_checkpoint};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::vector::collection::VectorCollection;
use crate::types::{Lsn, TenantId};

/// A decoded generation: every index it holds, keyed exactly as
/// `CoreLoop::vector_collections` keys them.
type DecodedVectorGeneration = HashMap<(DatabaseId, TenantId, String), VectorCollection>;

impl CoreLoop {
    /// Load HNSW checkpoints from disk on startup, before WAL replay.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/vector-ckpt/core-{core_id}/`), so no core-ownership filter
    /// on the filename is needed — a core only ever sees its own indexes. Only
    /// the generation the manifest names is read: files under a superseded
    /// generation are unreachable by construction, which is what stops an index
    /// emptied or dropped since the last cycle from coming back.
    ///
    /// WAL replay then only needs to process entries after the checkpoint LSN.
    ///
    /// # Fail-stop on corruption
    ///
    /// A vector checkpoint is the only non-WAL home of `VectorOp::Insert`
    /// vectors once the WAL below its LSN has been truncated, so a checkpoint
    /// that exists but cannot be read or decoded is unrecoverable data loss.
    /// This returns `Err` in that case instead of skipping the file, and the
    /// boot sequence (`load_boot_checkpoints`) refuses to bring the core up. An
    /// absent checkpoint directory — or one with no manifest — is not an error:
    /// it just means nothing has been published yet, and WAL replay
    /// reconstructs everything.
    pub fn load_vector_checkpoints(&mut self) -> crate::Result<()> {
        let ckpt_dir = vector_ckpt_dir(&self.data_dir, self.core_id);
        if !ckpt_dir.exists() {
            return Ok(());
        }
        let Some(manifest) = read_vector_manifest_at(&ckpt_dir)? else {
            return Ok(());
        };
        let gen_dir = vector_ckpt_gen_dir(&ckpt_dir, manifest.generation);

        // Decode the WHOLE generation before installing any of it. The manifest
        // promises a complete set at one LSN; installing a subset and then
        // claiming that LSN as this engine's durable point would authorise
        // truncating the WAL records of the indexes that failed to decode.
        let decoded = self.decode_vector_generation(&gen_dir)?;

        let loaded = decoded.len();
        let mut vectors = 0usize;
        for (key, mut collection) in decoded {
            collection.set_seal_threshold(self.vector_tuning.seal_threshold);
            vectors += collection.len();
            self.vector_collections.insert(key, collection);
        }

        // Claimed only once every index is in: this LSN is what a failed flush
        // clamps truncation to, so claiming it over a half-restored generation
        // would authorise deleting the records that would have completed it.
        self.floors.vector_durable_lsn = Lsn::new(manifest.replay.prefix);
        let replay_prefix = manifest.replay.prefix;
        let applied_ranges = manifest.replay.applied_above.len();
        self.floors.replay_floors.vector.set(manifest.replay);

        info!(
            core = self.core_id,
            generation = manifest.generation,
            loaded,
            vectors,
            replay_prefix,
            applied_ranges,
            "vector checkpoint restored"
        );
        Ok(())
    }

    /// Read and decode every index file in a generation.
    ///
    /// `Err` if any file is unreadable, unparseable, or undecodable — the caller
    /// then restores nothing.
    fn decode_vector_generation(
        &self,
        gen_dir: &std::path::Path,
    ) -> crate::Result<DecodedVectorGeneration> {
        let entries = std::fs::read_dir(gen_dir)
            .map_err(|e| storage_err(gen_dir, "read live generation dir", &e))?;

        let mut decoded = DecodedVectorGeneration::new();
        for entry in entries {
            let entry = entry.map_err(|source| CheckpointDecodeError::DirEntry { source })?;
            let path = entry.path();
            if !is_keyed_checkpoint_path(&path) {
                continue;
            }

            // A framing/CRC fault, a key fault, or a decode fault below is
            // fail-stop, not a skip: the file is present, so its bytes are the
            // only surviving copy of these vectors once the WAL below the
            // generation's LSN has been truncated. This directory is
            // engine-private, so a key that is not a vector key is corruption.
            let (stored, bytes) = read_keyed_checkpoint(&path)?;
            let key = vector_map_key(&stored).ok_or_else(|| CheckpointDecodeError::KeyShape {
                path: path.clone(),
                stored: stored.to_string(),
                expected: "vector",
            })?;
            let kek = self.segment_keks.vector_checkpoint_kek.as_ref();
            let memory = nodedb_mem::ScopedMemory::new(
                self.governor.clone(),
                key.0,
                key.1,
                nodedb_mem::EngineId::Vector,
            );
            let collection = VectorCollection::from_checkpoint(&bytes, kek, memory)?;
            decoded.insert(key, collection);
        }
        Ok(decoded)
    }
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
