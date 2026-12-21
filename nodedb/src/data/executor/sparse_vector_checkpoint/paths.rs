// SPDX-License-Identifier: BUSL-1.1

//! Filesystem naming for sparse-vector checkpoints: directories, generation
//! directories, and the per-index checkpoint key.
//!
//! The write path, the load path, and reclaim all build every key through
//! these helpers so the three can never drift. Each index is checkpointed to
//! `{hash(key)}.ckpt`, where the key is `(db, tid, collection, field)` and the
//! file stores it.

use nodedb_types::DatabaseId;

use crate::data::executor::checkpoint_key::{CheckpointEngine, CheckpointKey};
use crate::types::TenantId;

/// Filename of the manifest that names the live generation.
pub(crate) const SPARSE_VECTOR_CKPT_MANIFEST: &str = "MANIFEST";

/// Canonical path for a core's sparse-vector checkpoint directory.
///
/// The per-core subdir is required because `data_dir` is shared across all TPC
/// cores; without it, cores would race-overwrite each other's files and persist
/// only a partial fragment. It also means the loader needs no core-ownership
/// filter — a core only ever sees its own indexes.
pub(crate) fn sparse_vector_ckpt_dir(
    data_dir: &std::path::Path,
    core_id: usize,
) -> std::path::PathBuf {
    data_dir
        .join("sparse-vector-ckpt")
        .join(format!("core-{core_id}"))
}

/// Directory holding one generation's per-index files.
pub(crate) fn sparse_vector_ckpt_gen_dir(
    ckpt_dir: &std::path::Path,
    generation: u64,
) -> std::path::PathBuf {
    ckpt_dir.join(format!("gen-{generation}"))
}

/// The checkpoint key for one sparse-vector index.
pub(crate) fn sparse_vector_ckpt_key(db: u64, tid: u64, coll: &str, field: &str) -> CheckpointKey {
    CheckpointKey::new(
        CheckpointEngine::SparseVector,
        db,
        tid,
        vec![coll.to_string(), field.to_string()],
    )
}

/// The `(db, tid, collection, field)` map key a stored key restores under, or
/// `None` when the key is not a sparse-vector key.
pub(crate) fn sparse_vector_map_key(
    key: &CheckpointKey,
) -> Option<(DatabaseId, TenantId, String, String)> {
    match (key.engine, key.parts.as_slice()) {
        (CheckpointEngine::SparseVector, [coll, field]) => Some((
            DatabaseId::new(key.database_id),
            TenantId::new(key.tenant_id),
            coll.clone(),
            field.clone(),
        )),
        _ => None,
    }
}

#[cfg(test)]
#[path = "paths_tests.rs"]
mod tests;
