// SPDX-License-Identifier: BUSL-1.1

//! The CRDT checkpoint load path: read the published generation whole and
//! import every collection's Loro snapshot.

use tracing::info;

use super::manifest::{read_crdt_manifest_at, storage_err};
use super::paths::{crdt_ckpt_dir, crdt_ckpt_gen_dir, crdt_map_key};
use crate::data::executor::checkpoint_decode_error::CheckpointDecodeError;
use crate::data::executor::checkpoint_key::{is_keyed_checkpoint_path, read_keyed_checkpoint};
use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

/// One collection's restored snapshot, read before anything is imported.
struct DecodedCrdtCollection {
    database_id: crate::types::DatabaseId,
    tenant_id: crate::types::TenantId,
    collection: String,
    snapshot: Vec<u8>,
}

impl CoreLoop {
    /// Load CRDT checkpoints from disk on startup, before WAL replay.
    ///
    /// Reads this core's own checkpoint directory only
    /// (`{data_dir}/crdt-ckpt/core-{core_id}/`), and within it only the
    /// generation the manifest names. A collection dropped since the last cycle
    /// has no file in the live generation, so it does not come back — under the
    /// previous flat layout its file survived every subsequent cycle and
    /// reloaded at boot forever.
    ///
    /// Each file is a full Loro snapshot; importing it is the same idempotent
    /// `state.import` used by delta apply, so a subsequent WAL replay that
    /// re-imports deltas already folded into the checkpoint is a safe no-op.
    ///
    /// # Fail-stop on corruption
    ///
    /// The CRDT checkpoint contributes a durable LSN that gates WAL truncation,
    /// so once truncation has passed it a corrupt checkpoint is unrecoverable:
    /// a read failure, an unparseable filename, a failed CRDT engine create, or
    /// a rejected Loro import all propagate as `Err` and the boot sequence
    /// refuses to bring the core up, instead of silently serving truncated
    /// state. An absent checkpoint directory — or one with no manifest — is not
    /// an error: WAL replay reconstructs everything.
    pub fn load_crdt_checkpoints(&mut self) -> crate::Result<()> {
        let crs = self.crs_context();
        let ckpt_dir = crdt_ckpt_dir(&self.data_dir, self.core_id);
        if !ckpt_dir.exists() {
            return Ok(());
        }
        let Some(manifest) = read_crdt_manifest_at(&ckpt_dir)? else {
            return Ok(());
        };
        let gen_dir = crdt_ckpt_gen_dir(&ckpt_dir, manifest.generation);

        // Read the WHOLE generation before importing any of it, so a file that
        // cannot be read aborts boot rather than leaving half the tenants at
        // this generation's version and half at nothing.
        let decoded = self.read_crdt_generation(&gen_dir)?;

        let loaded = decoded.len();
        for entry in decoded {
            let engine = self.get_crdt_engine(entry.database_id, entry.tenant_id)?;
            engine.import_snapshot_bytes(&entry.collection, &entry.snapshot, &crs)?;
        }

        self.floors.crdt_durable_lsn = Lsn::new(manifest.durable_through_lsn);

        info!(
            core = self.core_id,
            generation = manifest.generation,
            loaded,
            durable_through_lsn = manifest.durable_through_lsn,
            "CRDT checkpoint restored"
        );
        Ok(())
    }

    /// Read every collection file in a generation without importing any of it.
    fn read_crdt_generation(
        &self,
        gen_dir: &std::path::Path,
    ) -> crate::Result<Vec<DecodedCrdtCollection>> {
        let entries = std::fs::read_dir(gen_dir)
            .map_err(|e| storage_err(gen_dir, "read live generation dir", &e))?;

        let mut decoded = Vec::new();
        for entry in entries {
            let entry = entry.map_err(|source| CheckpointDecodeError::DirEntry { source })?;
            let path = entry.path();
            if !is_keyed_checkpoint_path(&path) {
                continue;
            }

            // This directory is engine-private, so a stored key that is not a
            // CRDT key is a corrupted real checkpoint, not a foreign file.
            let (stored, snapshot) = read_keyed_checkpoint(&path)?;
            let (database_id, tenant_id, collection) =
                crdt_map_key(&stored).ok_or_else(|| CheckpointDecodeError::KeyShape {
                    path: path.clone(),
                    stored: stored.to_string(),
                    expected: "crdt",
                })?;
            decoded.push(DecodedCrdtCollection {
                database_id: crate::types::DatabaseId::new(database_id),
                tenant_id: crate::types::TenantId::new(tenant_id),
                collection,
                snapshot,
            });
        }
        Ok(decoded)
    }
}

#[cfg(test)]
#[path = "load_tests.rs"]
mod tests;
