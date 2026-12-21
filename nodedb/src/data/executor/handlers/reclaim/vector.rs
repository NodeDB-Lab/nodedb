// SPDX-License-Identifier: BUSL-1.1

//! Vector engine reclaim — unlink a dropped collection's HNSW checkpoint files.
//!
//! Checkpoint layout:
//! `{data_dir}/vector-ckpt/core-{n}/gen-{m}/{hash(key)}.ckpt`, where the key
//! comes from `vector_ckpt_key` and names the bare collection or one of its
//! named-field indexes, with each core's `MANIFEST` naming its live generation.
//! Each file stores its key, and reclaim matches files by that stored key.
//! Reclaim of a whole collection walks EVERY core's directory — the caller does
//! not know which core(s) ever held the collection — and resolves each core's
//! live generation through the same manifest reader the load path uses, so the
//! two can never disagree about which files are reachable.
//!
//! Unlinking a file out of a published generation does not break the manifest's
//! promise. That promise is about the collections that are LIVE, and this runs
//! only once a collection is dropped: the load path restoring nothing for it is
//! the correct outcome, and leaving the file would resurrect a dropped
//! collection's index on the next boot.

use std::path::Path;

use super::keyed::{reclaim_keyed_exact, reclaim_keyed_matching};
use super::{ReclaimError, ReclaimStats, Result};
use crate::data::executor::checkpoint_key::CheckpointKey;
use crate::data::executor::vector_checkpoint::{
    read_vector_manifest_at, vector_ckpt_dir, vector_ckpt_gen_dir, vector_ckpt_key, vector_map_key,
};

/// Unlink every vector checkpoint file for `(database_id, tenant_id, collection)`
/// across every core's live generation. Returns stats; idempotent (missing
/// files count as 0).
pub fn reclaim_vector_checkpoints(
    data_dir: &Path,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> Result<ReclaimStats> {
    let root = data_dir.join("vector-ckpt");
    let cores = match std::fs::read_dir(&root) {
        Ok(entries) => entries,
        Err(source) if source.kind() == std::io::ErrorKind::NotFound => {
            return Ok(ReclaimStats::default());
        }
        Err(source) => {
            return Err(ReclaimError::Io {
                operation: "read vector checkpoint root",
                path: root,
                source,
            });
        }
    };

    // A key belongs to the collection when it names the bare collection or one
    // of its field indexes (`{collection}:{field}`). Comparing the decoded key,
    // not a name prefix, keeps "docs" from matching "docs_archive".
    let field_prefix = format!("{collection}:");
    let matches = |key: &CheckpointKey| {
        vector_map_key(key).is_some_and(|(db, tid, coll_key)| {
            db.as_u64() == database_id
                && tid.as_u64() == tenant_id
                && (coll_key == collection || coll_key.starts_with(&field_prefix))
        })
    };

    let mut stats = ReclaimStats::default();
    for core_entry in cores {
        let core_entry = core_entry.map_err(|source| ReclaimError::Io {
            operation: "read vector checkpoint core entry",
            path: root.clone(),
            source,
        })?;
        let core_dir = core_entry.path();
        if !core_dir.is_dir() {
            continue;
        }
        let Some(gen_dir) = live_generation_dir(&core_dir)? else {
            continue;
        };
        reclaim_keyed_matching("vector", &gen_dir, &[], matches, &mut stats)?;
    }
    Ok(stats)
}

/// Resolve one core's live generation directory, or `Ok(None)` when the core
/// has published nothing.
///
/// A corrupt manifest is fail-closed: skipping it could release a same-name
/// CREATE while the predecessor's index files remain reachable.
fn live_generation_dir(core_dir: &Path) -> Result<Option<std::path::PathBuf>> {
    match read_vector_manifest_at(core_dir) {
        Ok(Some(manifest)) => Ok(Some(vector_ckpt_gen_dir(core_dir, manifest.generation))),
        Ok(None) => Ok(None),
        Err(error) => Err(ReclaimError::Manifest {
            engine: "vector",
            path: core_dir.join("MANIFEST"),
            detail: error.to_string(),
        }),
    }
}

/// Unlink the checkpoint of exactly one vector index on one core — the `.ckpt`
/// whose key is `{coll}` for the default field, or `{coll}:{field}` for a named
/// one — leaving every other index of the same collection in place.
/// Idempotent.
///
/// Unlike [`reclaim_vector_checkpoints`], this does not fan out across every
/// core's subdirectory: `VectorOp::DropIndex` runs independently on each core
/// that owns a copy of the collection's in-memory state, and each such core
/// unlinks only the file it itself could have written — its own core id's live
/// generation. That keeps concurrent cores dropping the same index from
/// touching each other's subdirectories.
pub fn reclaim_vector_index_checkpoint(
    data_dir: &Path,
    core_id: usize,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    field_name: &str,
) -> Result<ReclaimStats> {
    let coll_key = if field_name.is_empty() {
        collection.to_string()
    } else {
        format!("{collection}:{field_name}")
    };
    let key = vector_ckpt_key(database_id, tenant_id, &coll_key);
    let core_dir = vector_ckpt_dir(data_dir, core_id);
    let Some(gen_dir) = live_generation_dir(&core_dir)? else {
        return Ok(ReclaimStats::default());
    };
    let mut stats = ReclaimStats::default();
    reclaim_keyed_exact("vector", &gen_dir, &key, &[], &mut stats)?;
    Ok(stats)
}

#[cfg(test)]
#[path = "vector_tests.rs"]
mod tests;
