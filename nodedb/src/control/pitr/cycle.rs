// SPDX-License-Identifier: BUSL-1.1

//! One base snapshot run after the capture: write the base, apply retention,
//! garbage-collect unlisted chunks and archived WAL, and build the new
//! catalog.

use std::num::NonZeroUsize;
use std::sync::Arc;

use object_store::ObjectStore;
use tracing::warn;

use super::chunk_gc::collect_unreferenced_chunks;
use super::node_life::NodeLife;
use super::pins::pending_pin_name;
use super::retention::{ListedBase, list_snapshots, plan_retention, wal_floor};
use super::state::PitrState;
use super::wal_gc::collect_archived_wal;
use crate::data::snapshot::NodeSnapshot;
use crate::storage::cold::ColdStorage;
use crate::storage::snapshot::{SnapshotCatalog, SnapshotMeta};
use crate::storage::snapshot_writer::{
    BasePlan, CdcParams, ChunkUploads, WrittenBase, delete_snapshot, list_cold_segments,
    write_base_snapshot,
};

/// Everything a run needs besides the captured images.
pub struct BaseCycle<'a> {
    /// The snapshot store root. Bases go under the node life directory.
    pub root: &'a Arc<dyn ObjectStore>,
    /// Cold storage: the WAL archive and the tiered segments a base relies
    /// on. `None` references no segment and skips WAL garbage collection.
    pub cold: Option<&'a ColdStorage>,
    pub life: &'a NodeLife,
    /// Holds the cold and chunk pins the run installs and releases, and the
    /// catalog that names the parent of the new base.
    pub state: &'a PitrState,
    pub encryption_key: &'a nodedb_wal::crypto::WalEncryptionKey,
    pub retention: NonZeroUsize,
    pub chunk_params: CdcParams,
}

/// What one run did.
#[derive(Debug)]
pub struct CycleOutcome {
    pub base: SnapshotMeta,
    pub uploads: ChunkUploads,
    /// The catalog after retention. `None` when the listing failed: the
    /// caller then adds `base` to the catalog it holds.
    pub catalog: Option<SnapshotCatalog>,
    pub deleted_bases: usize,
    pub collected_chunks: u64,
    pub collected_segments: u64,
    /// The first retention or garbage-collection error. The base itself is
    /// written.
    pub cleanup_error: Option<crate::Error>,
}

impl BaseCycle<'_> {
    /// Write a base from `cores` and `node`, then apply retention and
    /// garbage collection.
    ///
    /// Archived WAL is collected only below the floor of every base still in
    /// the store, a base whose delete failed included. Neither WAL nor chunks
    /// are collected while a snapshot prefix holds a manifest that does not
    /// load: that prefix can be a base still needing them.
    ///
    /// The cold keys and chunk ids of a base are pinned before the base
    /// relies on them, and released only when retention deletes it.
    pub async fn run(
        &self,
        cores: Vec<(usize, Vec<u8>)>,
        node: NodeSnapshot,
    ) -> crate::Result<CycleOutcome> {
        let store = self.life.snapshot_store(self.root);
        let pending = pending_pin_name();
        let written = self.write_pinned(&store, &pending, cores, node).await;
        let Pinned {
            written,
            cold_segments,
            chunk_ids,
        } = {
            let mut cold_pins = self.state.cold_pins().write().await;
            let mut chunk_pins = self.state.chunk_pins().write().await;
            match written {
                Ok(pinned) => {
                    cold_pins.rename(&pending, &pinned.written.prefix);
                    chunk_pins.rename(&pending, &pinned.written.prefix);
                    pinned
                }
                Err(e) => {
                    cold_pins.unpin(&pending);
                    chunk_pins.unpin(&pending);
                    return Err(e);
                }
            }
        };
        let WrittenBase {
            meta: base,
            prefix,
            uploads,
        } = written;
        let mut outcome = CycleOutcome {
            base: base.clone(),
            uploads,
            catalog: None,
            deleted_bases: 0,
            collected_chunks: 0,
            collected_segments: 0,
            cleanup_error: None,
        };

        let listed = match list_snapshots(&store, self.encryption_key).await {
            Ok(listed) => listed,
            Err(e) => {
                outcome.cleanup_error = Some(e);
                return Ok(outcome);
            }
        };
        let mut bases = listed.bases;
        if !bases.iter().any(|listed_base| listed_base.prefix == prefix) {
            bases.push(ListedBase {
                prefix: prefix.clone(),
                meta: base,
                cold_segments,
                chunk_ids,
            });
        }

        let plan = plan_retention(bases, &prefix, self.retention);
        let mut remaining = plan.keep;
        for old in plan.delete {
            match delete_snapshot(&store, &old.prefix).await {
                Ok(()) => {
                    self.state.cold_pins().write().await.unpin(&old.prefix);
                    self.state.chunk_pins().write().await.unpin(&old.prefix);
                    outcome.deleted_bases += 1;
                }
                Err(e) => {
                    warn!(prefix = %old.prefix, error = %e, "expired base snapshot not deleted");
                    remaining.push(old);
                    keep_first(&mut outcome.cleanup_error, e);
                }
            }
        }
        let complete = listed.unreadable.is_empty();
        self.state.cold_pins().write().await.rebuild(
            remaining
                .iter()
                .map(|kept| (kept.prefix.as_str(), kept.cold_segments.as_slice())),
            complete,
        );
        self.state.chunk_pins().write().await.rebuild(
            remaining
                .iter()
                .map(|kept| (kept.prefix.as_str(), kept.chunk_ids.as_slice())),
            complete,
        );
        let mut remaining: Vec<SnapshotMeta> =
            remaining.into_iter().map(|kept| kept.meta).collect();

        if !complete {
            let e = crate::Error::Storage {
                engine: "snapshot".into(),
                detail: format!(
                    "archived WAL and snapshot chunks kept: snapshot prefixes {:?} hold a \
                     manifest that does not load",
                    listed.unreadable
                ),
            };
            keep_first(&mut outcome.cleanup_error, e);
        } else {
            match collect_unreferenced_chunks(&store, self.state.chunk_pins()).await {
                Ok(collected) => outcome.collected_chunks = collected,
                Err(e) => keep_first(&mut outcome.cleanup_error, e),
            }
            if let (Some(cold), Some(floor)) = (self.cold, wal_floor(&remaining)) {
                match collect_archived_wal(cold, self.life, floor).await {
                    Ok(collected) => outcome.collected_segments = collected,
                    Err(e) => keep_first(&mut outcome.cleanup_error, e),
                }
            }
        }

        remaining.sort_by_key(|meta| (meta.applied_high_lsn, meta.created_at_us));
        let mut catalog = SnapshotCatalog::new();
        for meta in remaining {
            catalog.add(meta);
        }
        outcome.catalog = Some(catalog);
        Ok(outcome)
    }

    /// Pin the cold keys, plan the base, pin its chunk ids, and write it.
    /// Every pin is held under `pending`, and the caller moves or releases
    /// it, on error too.
    async fn write_pinned(
        &self,
        store: &Arc<dyn ObjectStore>,
        pending: &str,
        cores: Vec<(usize, Vec<u8>)>,
        node: NodeSnapshot,
    ) -> crate::Result<Pinned> {
        // Listed under the write lock, so no cold delete lands between the
        // listing and the pin.
        let cold_segments = {
            let mut pins = self.state.cold_pins().write().await;
            let keys = match self.cold {
                Some(cold) => list_cold_segments(&cold.object_store(), cold.prefix()).await?,
                None => Vec::new(),
            };
            pins.pin(pending, keys.clone());
            keys
        };
        let key = self.encryption_key.clone();
        let params = self.chunk_params;
        let plan = tokio::task::spawn_blocking(move || {
            BasePlan::new(cores, &node, cold_segments, &key, params)
        })
        .await
        .map_err(|e| crate::Error::Internal {
            detail: format!("base snapshot planning did not finish: {e}"),
        })??;
        let chunk_ids = plan.chunk_ids();
        // Pinned before the store is checked, so no chunk this base finds
        // present is collected before its manifest lands.
        self.state
            .chunk_pins()
            .write()
            .await
            .pin(pending, chunk_ids.clone());
        let parent = newest_base(&self.state.catalog());
        let written = write_base_snapshot(
            store,
            &plan,
            parent,
            &self.life.node_name(),
            self.encryption_key,
        )
        .await?;
        Ok(Pinned {
            written,
            cold_segments: plan.cold_segments().to_vec(),
            chunk_ids,
        })
    }
}

/// A written base with the keys it pinned.
struct Pinned {
    written: WrittenBase,
    cold_segments: Vec<String>,
    chunk_ids: Vec<String>,
}

/// The id of the newest base in `catalog`.
fn newest_base(catalog: &SnapshotCatalog) -> Option<u64> {
    catalog
        .all()
        .iter()
        .max_by_key(|meta| (meta.applied_high_lsn, meta.created_at_us))
        .map(|meta| meta.snapshot_id)
}

fn keep_first(slot: &mut Option<crate::Error>, error: crate::Error) {
    if slot.is_none() {
        *slot = Some(error);
    }
}

#[cfg(test)]
#[path = "cycle_tests.rs"]
mod tests;
