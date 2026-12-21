// SPDX-License-Identifier: BUSL-1.1

//! Snapshot restore: write a physical base snapshot into an empty data
//! directory.
//!
//! Restore is offline: the server must not run over `data_dir`. It runs in
//! two passes:
//!
//! 1. Validate: fetch and check every chunk, decode every image, check every
//!    destination path, and check every cold-tier segment the manifest names
//!    exists. Nothing is written.
//! 2. Write: fetch every image again, write each file to its original path,
//!    seed each core's Event Plane watermark, then seed the WAL so the next
//!    LSN minted lies above every LSN the snapshot holds. On any error the
//!    directory is emptied again.
//!
//! The server then boots normally over the directory: each engine loads its
//! captured files, and redb repairs the allocator state of each captured
//! store on first open.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use object_store::path::Path as ObjectPath;
use object_store::{ObjectStore, ObjectStoreExt};
use tracing::info;

use crate::data::executor::snapshot::layout::{EVENT_PLANE_DIR, check_restore_path};
use crate::data::snapshot::{CoreSnapshot, NodeSnapshot, SnapshotDir, SnapshotFile};
use crate::event::watermark::WatermarkStore;
use crate::storage::snapshot_files::{RestoreWriter, clear_dir_contents, require_empty_dir};
use crate::storage::snapshot_writer::{
    SnapshotManifest, load_core_snapshot, load_manifest, load_node_snapshot,
};
use crate::types::Lsn;

/// The WAL directory under the data directory, as `ServerConfig::wal_dir`
/// places it.
const WAL_DIR: &str = "wal";

/// Result of a snapshot restore.
#[derive(Debug, Clone)]
pub struct RestoreResult {
    pub snapshot_id: u64,
    /// The lowest per-core replay floor: WAL above it brings every core
    /// forward.
    pub replay_floor_lsn: Lsn,
    /// The highest LSN whose effect the restored files include.
    pub applied_high_lsn: Lsn,
    pub cores_restored: usize,
    pub files_restored: u64,
    pub bytes_restored: u64,
}

/// Where a restore reads from.
pub struct RestoreSource<'a> {
    pub prefix: &'a str,
    pub snapshot_store: &'a Arc<dyn ObjectStore>,
    /// The cold-tier store. Required when the manifest names cold segments.
    pub cold_store: Option<&'a Arc<dyn ObjectStore>>,
    pub encryption_key: &'a nodedb_wal::crypto::WalEncryptionKey,
    /// First LSN of the archived WAL the caller writes after the base.
    /// `None` when the base stands alone and the WAL seed is the whole log.
    pub wal_first_lsn: Option<u64>,
}

/// Restore the base snapshot `source` names into `data_dir`.
///
/// `data_dir` must be absent or empty. A non-empty directory is refused with
/// [`crate::Error::RestoreTargetNotEmpty`]. Every check runs before the first
/// write, and a failed write leaves `data_dir` empty.
pub async fn execute_restore(
    data_dir: &Path,
    source: &RestoreSource<'_>,
) -> crate::Result<RestoreResult> {
    require_empty_dir(data_dir)?;

    let manifest =
        load_manifest(source.snapshot_store, source.prefix, source.encryption_key).await?;
    info!(
        snapshot_id = manifest.meta.snapshot_id,
        applied_high_lsn = manifest.meta.applied_high_lsn.as_u64(),
        cores = manifest.num_cores,
        "starting snapshot restore"
    );
    let node = load_node_snapshot(source.snapshot_store, &manifest, source.encryption_key).await?;
    validate(source, &manifest, &node).await?;

    let (files_restored, bytes_restored) =
        write_or_discard(data_dir, source, &manifest, &node).await?;
    let result = RestoreResult {
        snapshot_id: manifest.meta.snapshot_id,
        replay_floor_lsn: manifest.meta.begin_lsn,
        applied_high_lsn: manifest.meta.applied_high_lsn,
        cores_restored: manifest.num_cores,
        files_restored,
        bytes_restored,
    };
    info!(
        snapshot_id = result.snapshot_id,
        applied_high_lsn = result.applied_high_lsn.as_u64(),
        files = result.files_restored,
        bytes = result.bytes_restored,
        "snapshot restore complete"
    );
    Ok(result)
}

/// Write one core's captured files into `data_dir`. The caller checks that
/// `data_dir` held nothing before the first write.
pub fn restore_core_snapshot(
    data_dir: &Path,
    core_id: usize,
    snapshot: &CoreSnapshot,
) -> crate::Result<(u64, u64)> {
    let mut writer = RestoreWriter::new(data_dir);
    write_core(&mut writer, core_id, snapshot)?;
    writer.finish()
}

/// Pass 1: everything a write can trip on, checked with nothing written.
async fn validate(
    source: &RestoreSource<'_>,
    manifest: &SnapshotManifest,
    node: &NodeSnapshot,
) -> crate::Result<()> {
    let mut paths = DestinationSet::default();
    paths.add_all(None, &node.files)?;
    let mut applied_high = 0u64;
    for core_id in 0..manifest.num_cores {
        let snapshot = load_core_snapshot(
            source.snapshot_store,
            source.prefix,
            manifest,
            core_id,
            source.encryption_key,
        )
        .await?;
        paths.add_all(Some(core_id), &snapshot.files)?;
        paths.add_all_dirs(core_id, &snapshot.dirs)?;
        applied_high = applied_high.max(snapshot.applied_high_lsn());
    }
    if applied_high != manifest.meta.applied_high_lsn.as_u64() {
        return Err(crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!(
                "snapshot {}: cores hold records through lsn {applied_high} but the \
                 manifest names lsn {}; the snapshot objects do not belong together",
                source.prefix,
                manifest.meta.applied_high_lsn.as_u64()
            ),
        });
    }
    check_wal_reaches_floor(source, manifest)?;
    check_cold_segments(source, manifest).await
}

/// The WAL written after the base must hold every record above the lowest
/// core floor. A later start leaves records no restored file and no WAL holds.
fn check_wal_reaches_floor(
    source: &RestoreSource<'_>,
    manifest: &SnapshotManifest,
) -> crate::Result<()> {
    let Some(first) = source.wal_first_lsn else {
        return Ok(());
    };
    let begin = manifest.meta.begin_lsn.as_u64();
    if first <= begin.saturating_add(1) {
        return Ok(());
    }
    Err(crate::Error::Storage {
        engine: "snapshot".into(),
        detail: format!(
            "snapshot {}: replay needs WAL from lsn {} but the restored WAL starts at \
             lsn {first}; restore from a base whose floor lies at or above lsn {}",
            source.prefix,
            begin.saturating_add(1),
            first.saturating_sub(1)
        ),
    })
}

/// Every cold-tier segment the snapshot relies on must still exist.
async fn check_cold_segments(
    source: &RestoreSource<'_>,
    manifest: &SnapshotManifest,
) -> crate::Result<()> {
    if manifest.cold_segments.is_empty() {
        return Ok(());
    }
    let cold = source.cold_store.ok_or_else(|| crate::Error::BadRequest {
        detail: format!(
            "snapshot {} relies on {} cold-tier segments; pass the cold store to restore it",
            source.prefix,
            manifest.cold_segments.len()
        ),
    })?;
    for key in &manifest.cold_segments {
        cold.head(&ObjectPath::from(key.as_str()))
            .await
            .map_err(|e| crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!(
                    "snapshot {} relies on cold segment {key}, which is not readable: {e}",
                    source.prefix
                ),
            })?;
    }
    Ok(())
}

/// Pass 2, emptying `data_dir` again when any write fails.
async fn write_or_discard(
    data_dir: &Path,
    source: &RestoreSource<'_>,
    manifest: &SnapshotManifest,
    node: &NodeSnapshot,
) -> crate::Result<(u64, u64)> {
    match write_all(data_dir, source, manifest, node).await {
        Ok(counts) => Ok(counts),
        Err(error) => Err(match clear_dir_contents(data_dir) {
            Ok(()) => error,
            Err(clear) => crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!(
                    "restore failed ({error}) and removing its partial files failed ({clear}); \
                     empty {} before retrying",
                    data_dir.display()
                ),
            },
        }),
    }
}

async fn write_all(
    data_dir: &Path,
    source: &RestoreSource<'_>,
    manifest: &SnapshotManifest,
    node: &NodeSnapshot,
) -> crate::Result<(u64, u64)> {
    let applied_high = manifest.meta.applied_high_lsn.as_u64();
    let wal_start = match source.wal_first_lsn {
        Some(first) => first,
        None => seed_first_lsn(applied_high)?,
    };
    let mut writer = RestoreWriter::new(data_dir);
    write_checked(&mut writer, None, &node.files)?;
    let watermarks = WatermarkStore::open(data_dir)?;
    writer.create_dir(Path::new(EVENT_PLANE_DIR))?;
    for core_id in 0..manifest.num_cores {
        // Fetched and checked again: pass 1 kept no core image, so memory
        // stays bounded by one image.
        let snapshot = load_core_snapshot(
            source.snapshot_store,
            source.prefix,
            manifest,
            core_id,
            source.encryption_key,
        )
        .await?;
        write_core(&mut writer, core_id, &snapshot)?;
        let watermark = restored_watermark(snapshot.replay_floor(), wal_start);
        watermarks.save(core_id, Lsn::new(watermark))?;
        info!(
            core_id,
            files = snapshot.files.len(),
            applied_high_lsn = snapshot.applied_high_lsn(),
            watermark_lsn = watermark,
            "core state restored"
        );
    }
    seed_wal(&mut writer, applied_high)?;
    writer.write(
        Path::new(crate::bootstrap::data_plane_cores::DATA_PLANE_CORES_FILE),
        format!("{}\n", manifest.num_cores).as_bytes(),
    )?;
    writer.finish()
}

/// The Event Plane watermark a restored core starts from.
///
/// Records at or below the core's floor are in the base, and their events
/// belong to the source node life. Records above it are in the restored WAL,
/// so the consumer replays them. A WAL that starts above the floor holds
/// nothing below its first LSN, so the watermark rises to just below it.
/// [`check_wal_reaches_floor`] keeps that rise to a base that stands alone.
fn restored_watermark(replay_floor: u64, wal_start: u64) -> u64 {
    replay_floor.max(wal_start.saturating_sub(1))
}

/// Write one core's files, then create each directory it names. A directory
/// that already holds a restored file is created again as a no-op.
fn write_core(
    writer: &mut RestoreWriter<'_>,
    core_id: usize,
    snapshot: &CoreSnapshot,
) -> crate::Result<()> {
    write_checked(writer, Some(core_id), &snapshot.files)?;
    for dir in &snapshot.dirs {
        let rel = check_restore_path(dir.component, Some(core_id), &dir.path)?;
        writer.create_dir(&rel)?;
    }
    Ok(())
}

fn write_checked(
    writer: &mut RestoreWriter<'_>,
    core_id: Option<usize>,
    files: &[SnapshotFile],
) -> crate::Result<()> {
    for file in files {
        let rel = check_restore_path(file.component, core_id, &file.path)?;
        writer.write(&rel, &file.bytes)?;
    }
    Ok(())
}

/// Every destination path of a restore, checked so no two files land on the
/// same path and no file lands where another needs a directory.
#[derive(Default)]
struct DestinationSet {
    files: BTreeSet<PathBuf>,
    dirs: BTreeSet<PathBuf>,
}

impl DestinationSet {
    fn add_all(&mut self, core_id: Option<usize>, files: &[SnapshotFile]) -> crate::Result<()> {
        for file in files {
            let rel = check_restore_path(file.component, core_id, &file.path)?;
            self.add(rel)?;
        }
        Ok(())
    }

    fn add(&mut self, rel: PathBuf) -> crate::Result<()> {
        let clash = self.files.contains(&rel)
            || self.dirs.contains(&rel)
            || rel.ancestors().skip(1).any(|dir| self.files.contains(dir));
        if clash {
            return Err(crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!(
                    "snapshot file {} collides with another file of the same snapshot",
                    rel.display()
                ),
            });
        }
        for dir in rel.ancestors().skip(1) {
            if !self.dirs.insert(dir.to_path_buf()) {
                break;
            }
        }
        self.files.insert(rel);
        Ok(())
    }

    fn add_all_dirs(&mut self, core_id: usize, dirs: &[SnapshotDir]) -> crate::Result<()> {
        for dir in dirs {
            let rel = check_restore_path(dir.component, Some(core_id), &dir.path)?;
            self.add_dir(rel)?;
        }
        Ok(())
    }

    /// A directory clashes only with a file at its own path or at an
    /// ancestor's. Two entries naming one directory agree.
    fn add_dir(&mut self, rel: PathBuf) -> crate::Result<()> {
        if rel.ancestors().any(|dir| self.files.contains(dir)) {
            return Err(crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!(
                    "snapshot directory {} collides with a file of the same snapshot",
                    rel.display()
                ),
            });
        }
        for dir in rel.ancestors() {
            if !self.dirs.insert(dir.to_path_buf()) {
                break;
            }
        }
        Ok(())
    }
}

/// Create an empty WAL segment whose first LSN is `applied_high + 1`.
///
/// The WAL resumes numbering at the first LSN of its last segment, so every
/// LSN minted after the restore lies above every LSN the captured files hold.
/// Restart replay skips a lower LSN as already applied.
fn seed_wal(writer: &mut RestoreWriter<'_>, applied_high: u64) -> crate::Result<()> {
    writer.write(&wal_segment_rel(seed_first_lsn(applied_high)?), &[])
}

/// First LSN of the seed segment a restore of a base holding records through
/// `applied_high` writes.
pub fn seed_first_lsn(applied_high: u64) -> crate::Result<u64> {
    applied_high
        .checked_add(1)
        .ok_or_else(|| crate::Error::Storage {
            engine: "snapshot".into(),
            detail: format!("snapshot applied_high_lsn {applied_high} leaves no LSN to resume at"),
        })
}

/// Path of the WAL segment starting at `first_lsn`, relative to the data
/// directory.
pub fn wal_segment_rel(first_lsn: u64) -> PathBuf {
    Path::new(WAL_DIR).join(nodedb_wal::segment::segment_filename(first_lsn))
}

/// Remove the empty seed segment [`execute_restore`] wrote, once restored WAL
/// segments supersede it: their records run past `applied_high`, so the
/// seed restarts numbering at an LSN they already hold.
pub fn discard_wal_seed(data_dir: &Path, applied_high: u64) -> crate::Result<()> {
    let path = data_dir.join(wal_segment_rel(seed_first_lsn(applied_high)?));
    // no-objectstore: the seed segment lives in the local WAL directory.
    std::fs::remove_file(&path).map_err(|e| crate::Error::Storage {
        engine: "snapshot".into(),
        detail: format!("remove WAL seed segment {}: {e}", path.display()),
    })?;
    let wal_dir = data_dir.join(WAL_DIR);
    nodedb_wal::segment::fsync_directory(&wal_dir).map_err(|e| crate::Error::Storage {
        engine: "snapshot".into(),
        detail: format!("fsync {}: {e}", wal_dir.display()),
    })
}

#[cfg(test)]
#[path = "snapshot_executor_tests.rs"]
mod tests;
