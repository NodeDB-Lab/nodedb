// SPDX-License-Identifier: BUSL-1.1

//! Spatial engine reclaim — unlink a dropped collection's R*-tree checkpoint
//! and docmap files.
//!
//! Checkpoint layout:
//! `{data_dir}/spatial-ckpt/core-{n}/gen-{m}/{hash(key)}.ckpt` plus its paired
//! `{hash(key)}.docmap`, with each core's `MANIFEST` naming its live
//! generation. Reclaim walks EVERY core's directory, because `data_dir` is
//! shared and the dropped collection may have been routed to any of them, and
//! resolves each core's live generation through the same manifest reader the
//! load path uses so the two can never disagree about which files are
//! reachable. Each `.ckpt` stores its key, and reclaim matches the stored key
//! through the SAME decoder the load path uses ([`spatial_map_key`]).
//!
//! Unlinking a file out of a published generation does not break the manifest's
//! promise. That promise is about the collections that are LIVE, and this runs
//! only once a collection is dropped: leaving the files would resurrect a
//! dropped collection's geometry on the next boot.

use std::path::Path;

use super::keyed::{reclaim_keyed_exact, reclaim_keyed_matching};
use super::{ReclaimError, ReclaimStats, Result};
use crate::data::executor::checkpoint_key::CheckpointKey;
use crate::data::executor::spatial_checkpoint::{
    read_spatial_manifest_at, spatial_ckpt_dir, spatial_ckpt_gen_dir, spatial_ckpt_key,
    spatial_map_key,
};
use crate::data::executor::spatial_key::SpatialIndexKey;

/// Extension of the doc_map companion that shares each R-tree's stem.
const DOCMAP_EXTENSION: &str = "docmap";

/// Unlink every spatial checkpoint + docmap file for
/// `(database_id, tenant_id, collection)`, across every core's live
/// generation. Returns stats; idempotent.
pub fn reclaim_spatial_checkpoints(
    data_dir: &Path,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> Result<ReclaimStats> {
    let root = data_dir.join("spatial-ckpt");
    let cores = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReclaimStats::default());
        }
        Err(source) => {
            return Err(ReclaimError::Io {
                operation: "read spatial checkpoint root",
                path: root,
                source,
            });
        }
    };

    // Every field index of the collection matches; the decoded key is
    // compared whole, so "places" never matches "places_archive".
    let matches = |key: &CheckpointKey| {
        spatial_map_key(key).is_some_and(|(db, tid, coll, _)| {
            db.as_u64() == database_id && tid.as_u64() == tenant_id && coll == collection
        })
    };

    let mut stats = ReclaimStats::default();
    for core_entry in cores {
        let core_entry = core_entry.map_err(|source| ReclaimError::Io {
            operation: "read spatial checkpoint core entry",
            path: root.clone(),
            source,
        })?;
        let core_dir = core_entry.path();
        if !core_dir.is_dir() {
            continue;
        }
        // No manifest means no reachable generation for this core, so there is
        // nothing a boot could restore and nothing to reclaim. A corrupt
        // manifest is fail-closed: skipping it could release a same-name CREATE
        // while predecessor files remain reachable.
        let gen_dir = match read_spatial_manifest_at(&core_dir) {
            Ok(Some(manifest)) => spatial_ckpt_gen_dir(&core_dir, manifest.generation),
            Ok(None) => continue,
            Err(error) => {
                return Err(ReclaimError::Manifest {
                    engine: "spatial",
                    path: core_dir.join("MANIFEST"),
                    detail: error.to_string(),
                });
            }
        };
        // Both the R-tree checkpoint AND its paired docmap go, or the docmap
        // is left orphaned with no checkpoint to resolve entries for.
        reclaim_keyed_matching(
            "spatial",
            &gen_dir,
            &[DOCMAP_EXTENSION],
            matches,
            &mut stats,
        )?;
    }
    Ok(stats)
}

/// Unlink the checkpoint and docmap files of one field index in core
/// `core_id`'s live generation, for a dropped column. A core unlinks only its
/// own files, so a DDL that reaches every core never races. Idempotent.
pub fn reclaim_spatial_field_checkpoint(
    data_dir: &Path,
    core_id: usize,
    index_key: &SpatialIndexKey,
) -> Result<ReclaimStats> {
    let (database_id, tenant_id, collection, field) = index_key;
    let core_dir = spatial_ckpt_dir(data_dir, core_id);
    let manifest = read_spatial_manifest_at(&core_dir).map_err(|error| ReclaimError::Manifest {
        engine: "spatial",
        path: core_dir.join("MANIFEST"),
        detail: error.to_string(),
    })?;
    let mut stats = ReclaimStats::default();
    if let Some(manifest) = manifest {
        reclaim_keyed_exact(
            "spatial",
            &spatial_ckpt_gen_dir(&core_dir, manifest.generation),
            &spatial_ckpt_key(database_id.as_u64(), tenant_id.as_u64(), collection, field),
            &[DOCMAP_EXTENSION],
            &mut stats,
        )?;
    }
    Ok(stats)
}

#[cfg(test)]
#[path = "spatial_tests.rs"]
mod tests;
