// SPDX-License-Identifier: BUSL-1.1

//! The spatial checkpoint load path: decode the published generation whole —
//! every R-tree WITH its doc_map — and install it.

use std::collections::HashMap;

use nodedb_types::DatabaseId;
use tracing::info;

use super::manifest::{read_spatial_manifest_at, storage_err};
use super::paths::{
    SPATIAL_DOCMAP_EXTENSION, spatial_ckpt_dir, spatial_ckpt_gen_dir, spatial_map_key,
};
use crate::data::executor::checkpoint_decode_error::CheckpointDecodeError;
use crate::data::executor::checkpoint_key::{
    is_keyed_checkpoint_path, read_keyed_checkpoint, read_keyed_checkpoint_expecting,
};
use crate::data::executor::core_loop::CoreLoop;
use crate::engine::spatial::RTree;
use crate::types::{Lsn, TenantId};

/// One index restored from a generation: its R-tree and the entry-id → document
/// -id pairs that give its entries an identity.
struct DecodedSpatialIndex {
    rtree: RTree,
    doc_entries: Vec<(u64, String)>,
}

/// A decoded generation, keyed exactly as `CoreLoop::spatial_indexes` keys it.
type DecodedSpatialGeneration =
    HashMap<(DatabaseId, TenantId, String, String), DecodedSpatialIndex>;

impl CoreLoop {
    /// Load R-tree checkpoints from disk on startup.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/spatial-ckpt/core-{core_id}/`), and within it only the
    /// generation the manifest names. Files under a superseded generation are
    /// unreachable by construction, which is what stops an index dropped since
    /// the last cycle from coming back.
    ///
    /// When `spatial_checkpoint_kek` is set, plaintext checkpoint files are
    /// rejected and encrypted files are decrypted before loading.
    ///
    /// A corrupt or unreadable generation (bad framing, bad CRC, a stored key
    /// that does not match its file name, a rejected R-tree decode, or a missing/corrupt docmap
    /// companion) is fail-stop: its `Err` propagates out of boot so the core
    /// refuses to come up, rather than silently loading a partial index once the
    /// WAL below the generation's LSN is already truncated. An absent checkpoint
    /// directory — or one with no manifest — is not corruption and stays
    /// `Ok(())`.
    pub fn load_spatial_checkpoints(&mut self) -> crate::Result<()> {
        let ckpt_dir = spatial_ckpt_dir(&self.data_dir, self.core_id);
        if !ckpt_dir.exists() {
            return Ok(());
        }
        let Some(manifest) = read_spatial_manifest_at(&ckpt_dir)? else {
            return Ok(());
        };
        let gen_dir = spatial_ckpt_gen_dir(&ckpt_dir, manifest.generation);

        // Decode the WHOLE generation before installing any of it: an R-tree
        // whose doc_map failed to decode must not be installed at all, because
        // its entries would resolve to no document.
        let decoded = self.decode_spatial_generation(&gen_dir)?;

        let loaded = decoded.len();
        let mut entries = 0usize;
        for ((db, tid, coll, field), index) in decoded {
            entries += index.rtree.len();
            for (entry_id, doc_id) in index.doc_entries {
                self.spatial_doc_map
                    .insert((db, tid, coll.clone(), field.clone(), entry_id), doc_id);
            }
            self.spatial_indexes
                .insert((db, tid, coll, field), index.rtree);
        }

        self.floors.spatial_durable_lsn = Lsn::new(manifest.durable_through_lsn);

        info!(
            core = self.core_id,
            generation = manifest.generation,
            loaded,
            entries,
            durable_through_lsn = manifest.durable_through_lsn,
            "spatial checkpoint restored"
        );
        Ok(())
    }

    /// Read and decode every R-tree/doc_map pair in a generation.
    fn decode_spatial_generation(
        &self,
        gen_dir: &std::path::Path,
    ) -> crate::Result<DecodedSpatialGeneration> {
        let dir_entries = std::fs::read_dir(gen_dir)
            .map_err(|e| storage_err(gen_dir, "read live generation dir", &e))?;

        let mut decoded = DecodedSpatialGeneration::new();
        for entry in dir_entries {
            let entry = entry.map_err(|source| CheckpointDecodeError::DirEntry { source })?;
            let path = entry.path();
            if !is_keyed_checkpoint_path(&path) {
                continue;
            }

            // This directory is engine-private (only this module's write path
            // creates `.ckpt` files here), so a stored key that is not a
            // spatial key is a corrupted real checkpoint, not a foreign file.
            let (stored, bytes) = read_keyed_checkpoint(&path)?;
            let key = spatial_map_key(&stored).ok_or_else(|| CheckpointDecodeError::KeyShape {
                path: path.clone(),
                stored: stored.to_string(),
                expected: "spatial",
            })?;
            let kek = self.segment_keks.spatial_checkpoint_kek.as_ref();
            let memory = nodedb_mem::ScopedMemory::new(
                self.governor.clone(),
                key.0,
                key.1,
                nodedb_mem::EngineId::Spatial,
            );
            let rtree = RTree::from_checkpoint(&bytes, kek, memory)?;

            // The doc_map is not optional company for the R-tree: the write
            // path always publishes both into the same generation, so a missing
            // or undecodable one here means the R-tree's entries would resolve
            // to no document at all — an inconsistent generation, not a
            // legitimate absence.
            let map_path =
                gen_dir.join(format!("{}.{SPATIAL_DOCMAP_EXTENSION}", stored.file_stem()));
            let map_bytes = read_keyed_checkpoint_expecting(&map_path, &stored)?;
            let doc_entries: Vec<(u64, String)> =
                zerompk::from_msgpack(&map_bytes).map_err(|source| {
                    CheckpointDecodeError::MsgpackDecode {
                        path: map_path,
                        source,
                    }
                })?;

            decoded.insert(key, DecodedSpatialIndex { rtree, doc_entries });
        }
        Ok(decoded)
    }
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
