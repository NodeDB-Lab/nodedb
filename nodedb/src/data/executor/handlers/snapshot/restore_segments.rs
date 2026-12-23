// SPDX-License-Identifier: BUSL-1.1

//! Segment-level restore helpers: flushed timeseries partitions and
//! plain-columnar engines.
//!
//! Split from `restore.rs` to keep each file under the 500-line limit.
//! All methods are `pub(super)` — called only from `restore.rs`.

use std::path::Path;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::timeseries_checkpoint::stamp::{TS_STAMP_FILE, write_ts_stamp};
use crate::storage::columnar_shared_surrogate::warn_shared_live_surrogates;
use crate::types::TsFlushedCollectionBlob;

/// The partition commit marker. A partition directory without it is treated as
/// absent by the boot registry, so it must be the LAST file written.
const PARTITION_META: &str = "partition.meta";

/// Write one restored partition file durably inside `dir`.
///
/// Routed through the shared WAL helper so the `write → sync_data → rename →
/// fsync_dir` ordering matches the partition writer's own and cannot drift.
/// That helper rejects a `filename` that is not one plain path component.
fn durable_write_into(dir: &Path, filename: &str, bytes: &[u8]) -> crate::Result<()> {
    nodedb_wal::segment::atomic_write_fsync(dir, filename, bytes).map_err(|e| {
        crate::Error::Storage {
            engine: "timeseries".into(),
            detail: format!(
                "restore: durable write {}: {e}",
                dir.join(filename).display()
            ),
        }
    })
}

fn fsync_dir(dir: &Path) -> crate::Result<()> {
    nodedb_wal::segment::fsync_directory(dir).map_err(|e| crate::Error::Storage {
        engine: "timeseries".into(),
        detail: format!("restore: fsync {}: {e}", dir.display()),
    })
}

impl CoreLoop {
    /// Restore flushed on-disk timeseries segment directories from snapshot blobs.
    ///
    /// For each captured partition:
    /// - Collision handling is fail-closed (no silent overwrites):
    ///   - If the partition dir already exists AND the registry already tracks a
    ///     partition at the same `min_ts`, we compare `row_count` and
    ///     `last_flushed_wal_lsn` to determine idempotency:
    ///     - Identical metadata → skip (idempotent re-apply).
    ///     - Different metadata → return `Storage` error (would clobber live data).
    ///   - Otherwise: create the directory, write all files, register in
    ///     `ts_registries` mirroring `flush_ts_collection`'s exact registration.
    ///
    /// `replace_mode` (Raft InstallSnapshot apply) SKIPS the fail-closed
    /// collision checks and OVERWRITES the partition directory and registry
    /// entry with the snapshot's version. `!replace_mode` (user RESTORE) keeps
    /// the fail-closed behavior described above.
    pub(super) fn restore_flushed_ts_segments(
        &mut self,
        blobs: &[TsFlushedCollectionBlob],
        replace_mode: bool,
    ) -> crate::Result<()> {
        for coll_blob in blobs {
            let (database_id, tenant_id, collection) =
                super::restore::parse_scoped_snapshot_key(&coll_blob.collection_key)?;

            // The collection name is parsed out of a snapshot-supplied key and
            // becomes the last component of the segment directory.
            if !nodedb_types::is_plain_path_component(&collection) {
                return Err(crate::Error::Storage {
                    engine: "timeseries".into(),
                    detail: format!(
                        "restore: snapshot key '{}' yields collection name '{collection}', \
                         which is not a plain path component",
                        coll_blob.collection_key,
                    ),
                });
            }

            let segment_dir = super::super::timeseries::paths::ts_collection_dir(
                &self.data_dir,
                database_id,
                tenant_id,
                &collection,
            );

            let reg_key = (
                nodedb_types::DatabaseId::new(database_id),
                crate::types::TenantId::new(tenant_id),
                collection.clone(),
            );
            // Under `replace_mode` the snapshot is authoritative for the
            // collection: the local aggregate state and its image give way to
            // the snapshot's, installed below once the partitions are in.
            if replace_mode {
                self.remove_cagg_image(database_id, tenant_id, &collection)?;
                self.continuous_agg_mgr
                    .reset_for_source(database_id, tenant_id, &collection);
            }
            // The snapshot's partitions replace any local directory they name.
            self.release_quarantined_segments(
                crate::storage::quarantine::QuarantineEngine::Timeseries,
                &reg_key,
            );

            for part_blob in &coll_blob.partitions {
                // Deserialize PartitionMeta from the embedded msgpack bytes.
                let meta: nodedb_types::timeseries::PartitionMeta =
                    zerompk::from_msgpack(&part_blob.meta_bytes).map_err(|e| {
                        crate::Error::Serialization {
                            format: "msgpack".into(),
                            detail: format!(
                                "restore: deserialize PartitionMeta for {}/{}: {e}",
                                collection, part_blob.dir_name
                            ),
                        }
                    })?;

                // `dir_name` and the file names below arrive inside the
                // snapshot blob — a Raft InstallSnapshot payload or a user
                // RESTORE. They are joined onto `segment_dir` and one of them
                // is handed to `remove_dir_all`, so a name that is not a single
                // plain component would read, write, and delete outside the
                // data directory.
                if !nodedb_types::is_plain_path_component(&part_blob.dir_name) {
                    return Err(crate::Error::Storage {
                        engine: "timeseries".into(),
                        detail: format!(
                            "restore: snapshot for collection '{collection}' carries partition \
                             directory name '{}', which is not a plain path component",
                            part_blob.dir_name,
                        ),
                    });
                }
                for (filename, _) in &part_blob.files {
                    if !nodedb_types::is_plain_path_component(filename) {
                        return Err(crate::Error::Storage {
                            engine: "timeseries".into(),
                            detail: format!(
                                "restore: snapshot partition '{}' of collection \
                                 '{collection}' carries file name '{filename}', which is not a \
                                 plain path component",
                                part_blob.dir_name,
                            ),
                        });
                    }
                }

                let partition_dir = segment_dir.join(&part_blob.dir_name);

                // Collision check: the registry already knows this partition
                // directory. A partition in another directory that shares its
                // `min_ts` is a different partition and stays. Skipped under
                // `replace_mode` (Raft install): the snapshot's partition
                // OVERWRITES the local one — the directory is wiped and
                // rewritten below, and `insert_partition` replaces the entry
                // filed for it.
                if !replace_mode
                    && let Some(registry) = self.ts_registries.get(&reg_key)
                    && let Some(existing) = registry
                        .key_of_dir(&part_blob.dir_name)
                        .and_then(|partition_key| registry.get(&partition_key))
                {
                    let is_identical = existing.meta.row_count == meta.row_count
                        && existing.meta.last_flushed_wal_lsn == meta.last_flushed_wal_lsn;
                    if is_identical {
                        // Idempotent: same partition already present, skip.
                        continue;
                    }
                    return Err(crate::Error::Storage {
                        engine: "timeseries".into(),
                        detail: format!(
                            "restore: partition collision for collection '{}' min_ts={}: \
                                 existing (rows={}, lsn={}) differs from snapshot \
                                 (rows={}, lsn={}); refusing to overwrite live data",
                            collection,
                            meta.min_ts,
                            existing.meta.row_count,
                            existing.meta.last_flushed_wal_lsn,
                            meta.row_count,
                            meta.last_flushed_wal_lsn,
                        ),
                    });
                }

                // Also check the filesystem: if the directory already exists
                // and is non-empty, treat it as a collision. Skipped under
                // `replace_mode` — the directory is removed and rewritten below.
                if !replace_mode && partition_dir.exists() {
                    let is_empty = std::fs::read_dir(&partition_dir)
                        .map_err(crate::Error::Io)
                        .map(|mut d| d.next().is_none())?;
                    if !is_empty {
                        return Err(crate::Error::Storage {
                            engine: "timeseries".into(),
                            detail: format!(
                                "restore: partition directory '{}' already exists for \
                                 collection '{}'; refusing to overwrite live data",
                                part_blob.dir_name, collection,
                            ),
                        });
                    }
                }

                // Stage the whole partition beside its final name, then swap it
                // in with a rename. The live directory is never destroyed
                // before the replacement is durable, so a crash at any point
                // leaves one COMPLETE partition rather than neither.
                //
                // Neither scratch name starts with `ts-`, which is the prefix
                // the boot registry scan and the orphan sweeper key on — a
                // half-finished restore is therefore invisible to both rather
                // than being adopted as a partition.
                let staging_name = format!("restore-stage-{}", part_blob.dir_name);
                let backup_name = format!("restore-backup-{}", part_blob.dir_name);
                let staging_dir = segment_dir.join(&staging_name);
                let backup_dir = segment_dir.join(&backup_name);
                for scratch in [&staging_dir, &backup_dir] {
                    if scratch.exists() {
                        // Remains of a restore that crashed mid-swap.
                        std::fs::remove_dir_all(scratch)?;
                    }
                }
                std::fs::create_dir_all(&staging_dir)?;

                // Segment files first; `partition.meta` is the commit point and
                // must not become visible before the columns it describes.
                for (filename, bytes) in &part_blob.files {
                    if filename.as_str() == PARTITION_META || filename.as_str() == TS_STAMP_FILE {
                        continue;
                    }
                    durable_write_into(&staging_dir, filename, bytes)?;
                }
                // A stamp names records of the core that wrote it, so the
                // snapshot's never applies here. The restored rows come from
                // no local record: the partition carries the collection's
                // local stamp, which names nothing new.
                let local_stamp = self
                    .ts_replay
                    .stamps
                    .get(&reg_key)
                    .cloned()
                    .unwrap_or_default();
                write_ts_stamp(&staging_dir, &local_stamp)?;
                if let Some((_, bytes)) = part_blob
                    .files
                    .iter()
                    .find(|(filename, _)| filename.as_str() == PARTITION_META)
                {
                    durable_write_into(&staging_dir, PARTITION_META, bytes)?;
                }
                fsync_dir(&staging_dir)?;

                if partition_dir.exists() {
                    nodedb_wal::segment::atomic_swap_dirs_fsync(
                        &segment_dir,
                        &part_blob.dir_name,
                        &backup_name,
                        &staging_name,
                    )
                    .map_err(|e| crate::Error::Storage {
                        engine: "timeseries".into(),
                        detail: format!("restore: swap partition {}: {e}", partition_dir.display()),
                    })?;
                    // The new partition is durably named; the old one is now
                    // pure garbage.
                    std::fs::remove_dir_all(&backup_dir)?;
                } else {
                    std::fs::rename(&staging_dir, &partition_dir)?;
                    fsync_dir(&segment_dir)?;
                }

                // Register the restored partition in ts_registries, mirroring
                // exactly the registration step in flush_ts_collection.
                let registry = self
                    .ts_registries
                    .entry(reg_key.clone())
                    .or_insert_with(|| {
                        crate::engine::timeseries::partition_registry::PartitionRegistry::new(
                            nodedb_types::timeseries::TieredPartitionConfig::origin_defaults(),
                        )
                    });
                let pe = crate::engine::timeseries::partition_registry::PartitionEntry {
                    meta,
                    dir_name: part_blob.dir_name.clone(),
                };
                // `insert_partition`, not `import`: partitions sharing a min_ts
                // must both stay reachable. Re-registering the same directory
                // is idempotent, which is what a repeated restore does.
                registry.insert_partition(pe);
            }
            // The restored partitions kept their directory names, so the
            // snapshot image's folded sets name them. Partitions no aggregate
            // holds after the merge fold on the maintenance tick.
            if !coll_blob.cagg_image.is_empty() {
                self.install_snapshot_cagg_image(
                    database_id,
                    tenant_id,
                    &collection,
                    &coll_blob.cagg_image,
                )?;
            }
        }
        Ok(())
    }

    /// Restore plain-columnar (and spatial) engine state from snapshot entries.
    ///
    /// For each `(collection_key, msgpack_bytes)` entry:
    /// - Deserialises the `ColumnarEngineSnapshot` from `msgpack_bytes`.
    /// - Reconstructs the `MutationEngine` via `MutationEngine::from_snapshot`.
    /// - Inserts the engine into `columnar_engines` and any returned flushed
    ///   segment blobs into `columnar_flushed_segments`.
    /// - Rebuilds the collection's geometry R-trees from the restored rows.
    ///
    /// **Collision handling depends on `replace_mode`:**
    /// - `!replace_mode` (user RESTORE): fail-closed — if either
    ///   `columnar_engines` or `columnar_flushed_segments` already contains an
    ///   entry for the key, return `Error::Storage` rather than silently
    ///   overwriting live data.
    /// - `replace_mode` (Raft InstallSnapshot apply): SKIP the guards and
    ///   OVERWRITE — the engine entry is replaced, and the flushed segments /
    ///   surrogates maps are SET to the snapshot's (the stale entries are removed
    ///   when the snapshot carries none) so they are never appended to stale
    ///   state.
    pub(super) fn restore_columnar_engines(
        &mut self,
        entries: &[(String, Vec<u8>)],
        replace_mode: bool,
    ) -> crate::Result<()> {
        for (collection_key, bytes) in entries {
            let (database_id, tenant_id, collection) =
                super::restore::parse_scoped_snapshot_key(collection_key)?;

            let engine_key = (
                nodedb_types::DatabaseId::new(database_id),
                crate::types::TenantId::new(tenant_id),
                collection.clone(),
            );

            // Fail-closed (user RESTORE only): refuse to overwrite any live
            // engine or flushed segment state that was present before this
            // restore call. Skipped under `replace_mode` (Raft install).
            if !replace_mode {
                if self.columnar_engines.contains_key(&engine_key) {
                    return Err(crate::Error::Storage {
                        engine: "columnar".into(),
                        detail: format!(
                            "restore: columnar engine already exists for collection '{collection}' \
                             (db={database_id}, tenant={tenant_id}); refusing to overwrite live data"
                        ),
                    });
                }
                if self.columnar_flushed_segments.contains_key(&engine_key) {
                    return Err(crate::Error::Storage {
                        engine: "columnar".into(),
                        detail: format!(
                            "restore: flushed segment state already exists for collection \
                             '{collection}' (db={database_id}, tenant={tenant_id}); \
                             refusing to overwrite live data"
                        ),
                    });
                }
            }

            let snap: nodedb_columnar::ColumnarEngineSnapshot = zerompk::from_msgpack(bytes)
                .map_err(|e| crate::Error::Serialization {
                    format: "msgpack".into(),
                    detail: format!(
                        "restore: deserialize ColumnarEngineSnapshot for '{collection}': {e}"
                    ),
                })?;

            let (engine, flushed, flushed_surrogates) =
                nodedb_columnar::MutationEngine::from_snapshot(snap).map_err(|e| {
                    crate::Error::Storage {
                        engine: "columnar".into(),
                        detail: format!(
                            "restore: from_snapshot for collection '{collection}': {e}"
                        ),
                    }
                })?;

            warn_shared_live_surrogates(&engine, &flushed_surrogates);
            // The snapshot's segments carry ids a corrupt local one had.
            self.release_quarantined_segments(
                crate::storage::quarantine::QuarantineEngine::Columnar,
                &engine_key,
            );
            // An R-tree image installed before this names rows by the key its
            // node indexed under. The rebuild indexes every restored row under
            // its primary key and drops the entries it cannot derive.
            self.restore_columnar_geometry_indexes(&engine_key, &engine, &flushed)?;
            self.columnar_engines.insert(engine_key.clone(), engine);
            if !flushed.is_empty() {
                self.columnar_flushed_segments
                    .insert(engine_key.clone(), flushed);
            } else if replace_mode {
                // Replace: the snapshot carries no flushed segments, so any stale
                // local entry must be dropped (not left behind to mismatch the
                // overwritten engine).
                self.columnar_flushed_segments.remove(&engine_key);
            }
            // The snapshot's versions carry ordinals another node stamped.
            self.fold_columnar_system_ordinals(&engine_key);
            // Re-attach the cross-engine surrogate sidecar under the SAME key so
            // prefiltered scans see flushed rows post-restore. `from_snapshot`
            // holds it to the flushed segment count, and order is preserved so
            // segment_id == index + 1 holds for the sidecar too.
            if !flushed_surrogates.is_empty() {
                self.columnar_flushed_surrogates
                    .insert(engine_key, flushed_surrogates);
            } else if replace_mode {
                // Replace: drop any stale surrogate sidecar when the snapshot
                // carries none, keeping the sidecar consistent with the
                // overwritten engine + flushed segments.
                self.columnar_flushed_surrogates.remove(&engine_key);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "restore_segments_tests.rs"]
mod tests;
