// SPDX-License-Identifier: BUSL-1.1

//! Merge of the partitions of one timeseries interval, on the core that owns
//! the collection.
//!
//! The maintenance tick merges up to `merge_groups_per_tick` groups that
//! [`merge_groups`] selects; a forced compaction merges every group. A merge
//! reads its sources whole, combines their rows ([`merge_sources`]), stages
//! the merged partition, and commits it with the manifest of `merge_commit`.
//! The rest of the merge (install, continuous aggregate names, source
//! removal) is [`CoreLoop::complete_ts_merge`], which also rolls a committed
//! merge forward when an earlier attempt stopped part way.
//!
//! A group merges only when every continuous aggregate record rooted at the
//! collection names all of its sources or none
//! (`ContinuousAggregateManager::merge_admissible`). Otherwise it waits.

use std::path::Path;

use nodedb_types::timeseries::{PartitionMeta, PartitionState};
use nodedb_wal::crypto::WalEncryptionKey;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::timeseries_checkpoint::stamp::{
    TsCollectionKey, TsReplayStamp, read_ts_stamp, write_ts_stamp,
};
use crate::engine::timeseries::columnar_memtable::ColumnarSchema;
use crate::engine::timeseries::columnar_segment::encrypt::encrypt_file;
use crate::engine::timeseries::columnar_segment::{ColumnarSegmentReader, ColumnarSegmentWriter};
use crate::engine::timeseries::merge::{
    MergeOutcome, MergeSource, merge_sources, schema_incompatibility,
};
use crate::engine::timeseries::partition_registry::PartitionEntry;
use crate::engine::timeseries::schema_evolution::{self, AddedTsColumn};

use super::merge_commit::{
    MergeManifest, commit_merge, finish_merge, install_merged, merged_partition_name,
    read_merge_manifest, remove_merge_staged, rename_in_image_file, staged_name,
};
use super::merge_select::{MergeBounds, merge_groups};
use super::partition_read::{partition_corrupt, read_ts_partition};

/// The read path name partition reads and corruption reports carry.
const SITE: &str = "partition_merge";
/// The file a partition's commit point is.
const META_FILE: &str = "partition.meta";

/// What one merge pass did.
#[derive(Debug, Default, Clone, Copy)]
pub(in crate::data::executor) struct MergePass {
    /// Groups merged.
    pub merged: usize,
    /// Collections skipped because their database is over its maintenance
    /// budget.
    pub deferred: usize,
}

impl CoreLoop {
    /// Merge the partition groups of every timeseries collection on this
    /// core. `force` merges every group, including intervals that have not
    /// ended, and ignores the per-tick and maintenance budgets.
    pub(in crate::data::executor) fn merge_ts_partitions(&mut self, force: bool) -> MergePass {
        let mut pass = MergePass::default();
        let mut remaining = if force {
            usize::MAX
        } else {
            self.ts_tuning.merge_groups_per_tick
        };
        if remaining == 0 {
            return pass;
        }
        let now_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| i64::try_from(d.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or(0);
        let budget = self.maintenance.maintenance_budget.clone();
        let keys: Vec<TsCollectionKey> = self.ts_registries.keys().cloned().collect();
        for key in keys {
            if remaining == 0 {
                break;
            }
            // The lease lives across the merge, so its drop records the
            // time the merge took against the database's budget.
            let _lease = match (force, budget.as_ref()) {
                (false, Some(tracker)) => match tracker.try_acquire(key.0, 0.0) {
                    Some(lease) => Some(lease),
                    None => {
                        pass.deferred += 1;
                        continue;
                    }
                },
                _ => None,
            };
            match self.merge_ts_collection(&key, now_ms, force, remaining) {
                Ok(merged) => {
                    pass.merged += merged;
                    remaining = remaining.saturating_sub(merged);
                }
                Err(e) => tracing::warn!(
                    core = self.core_id,
                    collection = %key.2,
                    error = %e,
                    "timeseries partition merge failed; the next maintenance pass retries"
                ),
            }
        }
        pass
    }

    /// Merge up to `limit` groups of one collection. Returns the number
    /// merged.
    fn merge_ts_collection(
        &mut self,
        key: &TsCollectionKey,
        now_ms: i64,
        force: bool,
        limit: usize,
    ) -> crate::Result<usize> {
        let ts_dir =
            super::paths::ts_collection_dir(&self.data_dir, key.0.as_u64(), key.1.as_u64(), &key.2);
        let bounds = MergeBounds {
            now_ms,
            quiet_ms: self.ts_tuning.merge_quiet_ms,
            max_rows: self.ts_tuning.merge_max_rows,
            bitemporal: self.is_bitemporal(key.0.as_u64(), key.1.as_u64(), &key.2),
            force,
        };
        // Most ticks find nothing to merge and touch no file.
        let has_groups = self
            .ts_registries
            .get(key)
            .is_some_and(|registry| !merge_groups(registry, bounds).is_empty());
        if !has_groups {
            return Ok(0);
        }
        // A committed merge finishes before a new one commits: a collection
        // holds one manifest. A committed flush installs first: its
        // partitions are not listed yet.
        self.roll_forward_ts_merge(key)?;
        if super::flush_commit::has_uninstalled_flush(&ts_dir)? {
            return Ok(0);
        }
        let groups = match self.ts_registries.get(key) {
            Some(registry) => merge_groups(registry, bounds),
            None => return Ok(0),
        };
        let mut merged = 0;
        for group in groups {
            if merged >= limit {
                break;
            }
            if self.merge_ts_group(key, &ts_dir, &group)? {
                merged += 1;
            }
        }
        Ok(merged)
    }

    /// Merge one group. `Ok(false)` when the group waits: a continuous
    /// aggregate record names some of its sources and not others, or the
    /// sources do not combine.
    fn merge_ts_group(
        &mut self,
        key: &TsCollectionKey,
        ts_dir: &Path,
        group: &[PartitionEntry],
    ) -> crate::Result<bool> {
        let (database_id, tenant_id, root) = (key.0.as_u64(), key.1.as_u64(), key.2.as_str());
        if !self.owns_cagg_root(database_id, root) {
            return Ok(false);
        }
        self.load_cagg_images(database_id, tenant_id, root);
        let sources: Vec<String> = group.iter().map(|e| e.dir_name.clone()).collect();
        if !self
            .continuous_agg_mgr
            .merge_admissible(database_id, tenant_id, root, &sources)
        {
            return Ok(false);
        }
        let added = self.ts_added_columns(key)?;
        let Some((manifest, meta)) = stage_merge(
            ts_dir,
            group,
            sources,
            self.segment_keks.ts_segment_kek.as_ref(),
            &added,
        )?
        else {
            return Ok(false);
        };
        commit_merge(ts_dir, &manifest)?;
        self.complete_ts_merge(key, ts_dir, &manifest, Some(meta))?;
        tracing::debug!(
            core = self.core_id,
            collection = root,
            merged = %manifest.installed,
            sources = manifest.sources.len(),
            "timeseries partitions merged"
        );
        Ok(true)
    }

    /// Finish the committed merge of `key`, if one is pending. Called before
    /// any work that lists or changes the collection's partitions.
    pub(in crate::data::executor) fn roll_forward_ts_merge(
        &mut self,
        key: &TsCollectionKey,
    ) -> crate::Result<()> {
        let ts_dir =
            super::paths::ts_collection_dir(&self.data_dir, key.0.as_u64(), key.1.as_u64(), &key.2);
        let Some(manifest) = read_merge_manifest(&ts_dir)? else {
            return Ok(());
        };
        self.complete_ts_merge(key, &ts_dir, &manifest, None)
    }

    /// Install a committed merge, rename its sources in the continuous
    /// aggregate records, write `cagg.state`, then remove the sources and the
    /// manifest. Each step is idempotent, so a merge that stopped part way
    /// finishes here. `meta` is the merged partition's meta when the caller
    /// holds it; otherwise it is read from disk.
    fn complete_ts_merge(
        &mut self,
        key: &TsCollectionKey,
        ts_dir: &Path,
        manifest: &MergeManifest,
        meta: Option<PartitionMeta>,
    ) -> crate::Result<()> {
        let (database_id, tenant_id, root) = (key.0.as_u64(), key.1.as_u64(), key.2.as_str());
        install_merged(ts_dir, manifest)?;
        let listed = self.ts_registries.get(key).is_some_and(|registry| {
            registry
                .iter()
                .any(|(_, entry)| entry.dir_name == manifest.installed)
        });
        let owns = self.owns_cagg_root(database_id, root);
        if !listed {
            let installed_dir = ts_dir.join(&manifest.installed);
            if !installed_dir.is_dir() {
                return Err(partition_corrupt(
                    &installed_dir,
                    "directory",
                    SITE,
                    "a committed merge names a merged partition that is missing",
                ));
            }
            let meta = match meta {
                Some(meta) => meta,
                None => ColumnarSegmentReader::read_meta(
                    &installed_dir,
                    self.segment_keks.ts_segment_kek.as_ref(),
                )
                .map_err(|e| partition_corrupt(&installed_dir, "meta", SITE, e))?,
            };
            if let Some(registry) = self.ts_registries.get_mut(key) {
                registry.install_merge(
                    PartitionEntry {
                        meta,
                        dir_name: manifest.installed.clone(),
                    },
                    &manifest.sources,
                );
            }
            if owns {
                self.load_cagg_images(database_id, tenant_id, root);
                if !self
                    .continuous_agg_mgr
                    .is_quarantined(database_id, tenant_id, root)
                {
                    self.continuous_agg_mgr.rename_merged(
                        database_id,
                        tenant_id,
                        root,
                        &manifest.sources,
                        &manifest.installed,
                    )?;
                }
            }
        }
        if owns {
            if self
                .continuous_agg_mgr
                .is_quarantined(database_id, tenant_id, root)
            {
                // The image is kept for repair: it takes the merged name on
                // disk, as boot recovery would give it.
                rename_in_image_file(ts_dir, manifest)?;
            } else {
                self.persist_cagg_image(database_id, tenant_id, root)?;
            }
        }
        finish_merge(ts_dir, manifest)?;
        self.release_ts_partitions(
            crate::types::DatabaseId::new(database_id),
            crate::types::TenantId::new(tenant_id),
            root,
            &manifest.sources,
        );
        Ok(())
    }
}

/// Read `group`, combine its rows and stage the merged partition under
/// `ts_dir`. Returns the manifest that commits it and its meta, or `None`
/// when the sources do not combine.
///
/// A source that predates a column of `added` is read with the column, each
/// of its rows holding the column's backfill. The merged partition stores
/// that value, so it reads as its sources read.
fn stage_merge(
    ts_dir: &Path,
    group: &[PartitionEntry],
    sources: Vec<String>,
    kek: Option<&WalEncryptionKey>,
    added: &[AddedTsColumn],
) -> crate::Result<Option<(MergeManifest, PartitionMeta)>> {
    // The schemas decide whether the group combines. Reading them first
    // keeps a group that never combines from being read whole every tick.
    let schemas = group
        .iter()
        .map(|entry| {
            let dir = ts_dir.join(&entry.dir_name);
            let mut schema = ColumnarSegmentReader::read_schema(&dir, kek)
                .map_err(|e| partition_corrupt(&dir, "schema", SITE, e))?;
            for column in schema_evolution::added_lacking(&schema, added) {
                schema.columns.push((column.name.clone(), column.col_type));
                schema.codecs.push(nodedb_codec::ColumnCodec::Auto);
            }
            Ok(schema)
        })
        .collect::<crate::Result<Vec<ColumnarSchema>>>()?;
    let schema_refs: Vec<&ColumnarSchema> = schemas.iter().collect();
    if let Some(reason) = schema_incompatibility(&schema_refs) {
        tracing::debug!(
            collection = %ts_dir.display(),
            %reason,
            "timeseries partitions left unmerged"
        );
        return Ok(None);
    }
    let mut inputs = Vec::with_capacity(group.len());
    let mut stamp: Option<TsReplayStamp> = None;
    for entry in group {
        let dir = ts_dir.join(&entry.dir_name);
        let mut partition = read_ts_partition(&dir, SITE, kek)?;
        partition.widen(added)?;
        let columns = partition
            .columns
            .into_iter()
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| partition_corrupt(&dir, "column", SITE, "a column did not read"))?;
        inputs.push(MergeSource {
            schema: partition.schema,
            columns,
            symbol_dicts: partition.sym_dicts,
            meta: entry.meta.clone(),
        });
        if let Some(source_stamp) = read_ts_stamp(&dir)? {
            stamp = Some(match stamp {
                Some(held) => held.union(&source_stamp),
                None => source_stamp,
            });
        }
    }
    let merged = match merge_sources(inputs)? {
        MergeOutcome::Merged(merged) => merged,
        MergeOutcome::Incompatible(reason) => {
            tracing::debug!(
                collection = %ts_dir.display(),
                %reason,
                "timeseries partitions left unmerged"
            );
            return Ok(None);
        }
    };

    // No manifest is present (the caller rolled any forward), so every
    // staged merge is the remains of one that never committed.
    remove_merge_staged(ts_dir)?;
    let installed = merged_partition_name(
        ts_dir,
        merged.drain.min_ts,
        merged.drain.max_ts,
        merged.last_flushed_wal_lsn,
    )?;
    let staged = staged_name(&installed);
    let staged_dir = ts_dir.join(&staged);
    std::fs::create_dir_all(&staged_dir).map_err(|e| storage(&staged_dir, "create", &e))?;
    // The stamp lands before `partition.meta`, the staged partition's commit
    // point, as a flush writes it. It names every record the sources' stamps
    // name, so the collection stamp does not change.
    if let Some(stamp) = stamp.as_ref() {
        write_ts_stamp(&staged_dir, stamp)?;
    }
    let mut meta = ColumnarSegmentWriter::new(ts_dir)
        .write_partition(
            &staged,
            &merged.drain.view(),
            merged.interval_ms,
            merged.last_flushed_wal_lsn,
            kek,
        )
        .map_err(|e| storage(&staged_dir, "write", &e))?;
    meta.state = PartitionState::Merged;
    // Every source of a group shares one TRUNCATE end (`merge_select`), and
    // the merged partition keeps it.
    meta.ended_at = group.first().and_then(|entry| entry.meta.ended_at);
    write_meta(&staged_dir, &meta, kek)?;
    Ok(Some((
        MergeManifest {
            staged,
            installed,
            sources,
        },
        meta,
    )))
}

/// Write `meta` as `dir`'s `partition.meta`, encrypted with `kek` when one
/// is installed, as the partition writer writes it.
fn write_meta(
    dir: &Path,
    meta: &PartitionMeta,
    kek: Option<&WalEncryptionKey>,
) -> crate::Result<()> {
    let json = sonic_rs::to_vec(meta).map_err(|e| crate::Error::Serialization {
        format: "json".into(),
        detail: format!("serialize {}: {e}", dir.join(META_FILE).display()),
    })?;
    let bytes = match kek {
        Some(key) => {
            encrypt_file(key, &json).map_err(|e| storage(dir, "encrypt the meta of", &e))?
        }
        None => json,
    };
    nodedb_wal::segment::atomic_write_fsync(dir, META_FILE, &bytes)
        .map_err(|e| storage(&dir.join(META_FILE), "write", &e))
}

fn storage(path: &Path, action: &str, detail: &dyn std::fmt::Display) -> crate::Error {
    crate::Error::Storage {
        engine: "timeseries".into(),
        detail: format!("partition merge: {action} {}: {detail}", path.display()),
    }
}

#[cfg(test)]
#[path = "partition_merge_tests.rs"]
mod tests;
