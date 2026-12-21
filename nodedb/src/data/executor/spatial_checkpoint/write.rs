// SPDX-License-Identifier: BUSL-1.1

//! The spatial checkpoint write path: export every live R-tree AND its doc_map
//! into a fresh generation, then publish the whole set with one atomic manifest
//! write.

use tracing::{info, warn};

use super::format::{SPATIAL_CKPT_FORMAT_VERSION, SpatialCheckpointManifest};
use super::manifest::{read_spatial_manifest_at, storage_err};
use super::paths::{
    SPATIAL_CKPT_MANIFEST, SPATIAL_DOCMAP_EXTENSION, spatial_ckpt_dir, spatial_ckpt_gen_dir,
    spatial_ckpt_key,
};
use crate::data::executor::checkpoint_key::{write_keyed_checkpoint, write_keyed_checkpoint_as};
use crate::data::executor::checkpoint_outcome::CheckpointOutcome;
use crate::data::executor::core_loop::CoreLoop;
use crate::types::Lsn;

impl CoreLoop {
    /// Flush every in-memory R-tree to disk and report the LSN they are now
    /// durable through, plus the number of checkpoint files published.
    ///
    /// When `spatial_checkpoint_kek` is set, checkpoint files are written
    /// encrypted (AES-256-GCM SEGV framing) and plaintext loads are refused.
    ///
    /// ## Why this returns a `Result` and an LSN
    ///
    /// `spatial_indexes` holds entries from two different write paths, and once
    /// the WAL is truncated only one of them still has a rebuild independent of
    /// this file:
    ///
    /// - Geometry on a COLUMNAR-family collection (`engine='spatial'`) is
    ///   re-derived at boot by `restore_columnar_geometry_indexes` from the rows
    ///   the columnar checkpoint restored, so it survives the loss of this file.
    /// - Geometry on a DOCUMENT collection is indexed by `apply_point_put_spatial`,
    ///   the same side-effect on both the live write and the WAL redo path, so it
    ///   is rebuilt at boot from every document `Put` still in the WAL. But
    ///   nothing re-derives it from the redb `sparse` store where the document
    ///   itself lives on. So once the WAL is truncated below a row's `Put`, this
    ///   checkpoint is the R-tree's only surviving copy of that row's geometry
    ///   entry.
    ///
    /// Rather than rank those two halves against each other at truncation time,
    /// the flush reports honestly for both: anything that cannot be published
    /// returns `Err`, and the caller clamps the reported checkpoint LSN to the
    /// last LSN the R-trees were known durable through. Over-reporting would
    /// drop geometry entries while the rows they point at survive — a spatial
    /// predicate silently stops matching rows a full scan still returns.
    ///
    /// The reported LSN is the checkpoint floor (`checkpoint_floor`): the
    /// checkpoint runs on the core's own thread between tasks, so every record
    /// at or below that outcome floor that this core applied is in the export
    /// below.
    pub(crate) fn checkpoint_spatial_indexes(&self) -> crate::Result<CheckpointOutcome> {
        let durable_lsn = self.checkpoint_floor();

        let ckpt_dir = spatial_ckpt_dir(&self.data_dir, self.core_id);
        std::fs::create_dir_all(&ckpt_dir).map_err(|e| storage_err(&ckpt_dir, "create dir", &e))?;

        // Never reuse a generation number: a reader holding the old manifest
        // must keep seeing an intact old generation until the new one is
        // published, so the new files cannot be written over the live ones.
        let live = read_spatial_manifest_at(&ckpt_dir)?;
        let generation = live.as_ref().map_or(0, |m| m.generation.wrapping_add(1));
        let gen_dir = spatial_ckpt_gen_dir(&ckpt_dir, generation);
        // A directory already at this exact generation can only be debris from a
        // cycle that failed before publishing (its manifest was never written),
        // so clearing it discards nothing reachable.
        if gen_dir.exists() {
            std::fs::remove_dir_all(&gen_dir)
                .map_err(|e| storage_err(&gen_dir, "clear stale generation dir", &e))?;
        }
        std::fs::create_dir_all(&gen_dir)
            .map_err(|e| storage_err(&gen_dir, "create generation dir", &e))?;

        let files_written = self.write_spatial_generation(&gen_dir)?;
        self.publish_spatial_generation(&ckpt_dir, generation, durable_lsn)?;

        // The previous generation is now unreachable. Removing it reclaims disk
        // but is NOT required for correctness — the manifest alone decides what
        // is live — so a failure here is logged, never propagated.
        if let Some(old) = live {
            let old_dir = spatial_ckpt_gen_dir(&ckpt_dir, old.generation);
            if old_dir.exists()
                && let Err(e) = std::fs::remove_dir_all(&old_dir)
            {
                warn!(
                    core = self.core_id,
                    dir = %old_dir.display(),
                    error = %e,
                    "failed to remove superseded spatial checkpoint generation; it is \
                     unreachable and will be retried next cycle"
                );
            }
        }

        info!(
            core = self.core_id,
            generation,
            files_written,
            total = self.spatial_indexes.len(),
            durable_through_lsn = durable_lsn.as_u64(),
            "spatial checkpoint published"
        );
        Ok(CheckpointOutcome {
            durable_lsn,
            files_written,
        })
    }

    /// Write one R-tree file and one doc_map file per live index into `gen_dir`.
    /// Returns the count of files written.
    ///
    /// The doc_map is never optional company for the R-tree:
    /// `load_spatial_checkpoints` needs it to map an entry id back to a document
    /// id, so an R-tree published without one restores as entries that resolve
    /// to nothing. It is written even when it holds no entries, so the pair on
    /// disk is always complete and the load path can treat a missing companion
    /// as the corruption it is.
    fn write_spatial_generation(&self, gen_dir: &std::path::Path) -> crate::Result<usize> {
        let kek = self.segment_keks.spatial_checkpoint_kek.as_ref();
        let mut files_written = 0usize;
        for ((db, tid, coll, field), rtree) in &self.spatial_indexes {
            let key = spatial_ckpt_key(db.as_u64(), tid.as_u64(), coll, field);
            let bytes = rtree
                .checkpoint_to_bytes(kek)
                .map_err(|e| storage_err(gen_dir, &format!("encode R-tree for {key}"), &e))?;
            // An R-tree emptied by deletes is written, not skipped: the encoder
            // always produces a header, so the file records that the index is
            // durably EMPTY. An index that has disappeared from the map
            // altogether writes nothing, and that is sound only because
            // `gen_dir` is FRESH — the previous generation is retired whole by
            // the manifest swing below, so "no file" restores as "no entries"
            // rather than leaving last cycle's populated pair reachable under a
            // manifest claiming a later LSN.
            write_keyed_checkpoint(gen_dir, &key, &bytes)
                .map_err(|e| storage_err(gen_dir, "publish checkpoint", &e))?;
            files_written += 1;

            let doc_entries: Vec<(u64, String)> = self
                .spatial_doc_map
                .iter()
                .filter(|((d, t, c, f, _), _)| d == db && t == tid && c == coll && f == field)
                .map(|((_, _, _, _, entry_id), doc_id)| (*entry_id, doc_id.clone()))
                .collect();
            let map_bytes =
                zerompk::to_msgpack_vec(&doc_entries).map_err(|e| crate::Error::Serialization {
                    format: "msgpack".to_string(),
                    detail: format!("spatial doc_map encode failed for {key}: {e}"),
                })?;
            write_keyed_checkpoint_as(gen_dir, &key, SPATIAL_DOCMAP_EXTENSION, &map_bytes)
                .map_err(|e| storage_err(gen_dir, "publish doc_map", &e))?;
            files_written += 1;
        }
        Ok(files_written)
    }

    /// Publish a written generation by atomically replacing the manifest.
    ///
    /// This single write is the commit point of the whole checkpoint, and it is
    /// what makes an R-tree and its doc_map ONE publication: before it, neither
    /// half of any pair is reachable; after it, both halves of every pair are.
    /// A crash between the two file writes can no longer leave generation N+1
    /// geometry paired with generation N identity, because the manifest naming
    /// N+1 was never written.
    fn publish_spatial_generation(
        &self,
        ckpt_dir: &std::path::Path,
        generation: u64,
        durable_through: Lsn,
    ) -> crate::Result<()> {
        let manifest = SpatialCheckpointManifest {
            format_version: SPATIAL_CKPT_FORMAT_VERSION,
            generation,
            durable_through_lsn: durable_through.as_u64(),
        };
        let bytes =
            zerompk::to_msgpack_vec(&manifest).map_err(|e| crate::Error::Serialization {
                format: "msgpack".to_string(),
                detail: format!("spatial checkpoint manifest encode failed: {e}"),
            })?;
        let path = ckpt_dir.join(SPATIAL_CKPT_MANIFEST);
        nodedb_wal::segment::write_checkpoint_framed(ckpt_dir, SPATIAL_CKPT_MANIFEST, &bytes)
            .map_err(|e| storage_err(&path, "publish manifest", &e))?;
        Ok(())
    }
}

#[cfg(test)]
#[path = "write_tests.rs"]
mod tests;
