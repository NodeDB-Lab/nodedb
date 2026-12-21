// SPDX-License-Identifier: BUSL-1.1

//! Filesystem naming for KV checkpoints: directories and the per-collection
//! checkpoint key.
//!
//! Both the write path (`write.rs`) and the load path (`load.rs`) build every
//! path through these helpers so the two can never drift. A path divergence
//! between writer and reader is silent, and its symptom is indistinguishable
//! from data loss.

use crate::data::executor::checkpoint_key::{CheckpointEngine, CheckpointKey};

/// Filename of the manifest that names the live generation.
pub(crate) const KV_CKPT_MANIFEST: &str = "MANIFEST";

/// Canonical path for a core's KV checkpoint directory.
///
/// The per-core subdir is required because `data_dir` is shared across all TPC
/// cores; without it, cores would race-overwrite each other's files and persist
/// only a partial fragment. It also means the loader needs no core-ownership
/// filter — a core only ever sees its own collections.
pub(crate) fn kv_ckpt_dir(data_dir: &std::path::Path, core_id: usize) -> std::path::PathBuf {
    data_dir.join("kv-ckpt").join(format!("core-{core_id}"))
}

/// Directory holding one generation's collection files.
pub(crate) fn kv_ckpt_gen_dir(ckpt_dir: &std::path::Path, generation: u64) -> std::path::PathBuf {
    ckpt_dir.join(format!("gen-{generation}"))
}

/// The checkpoint key for one collection. The KV map is keyed by
/// `(tenant, collection)` with no database id, so the key's database id is
/// always 0. The file name is a fixed-length hash of the key, and the file
/// stores the key.
pub(crate) fn kv_ckpt_key(tenant_id: u64, collection: &str) -> CheckpointKey {
    CheckpointKey::new(
        CheckpointEngine::Kv,
        0,
        tenant_id,
        vec![collection.to_string()],
    )
}

/// The `(tenant_id, collection)` a stored key restores under, or `None` when
/// the key is not a KV key.
pub(crate) fn kv_map_key(key: &CheckpointKey) -> Option<(u64, String)> {
    match (key.engine, key.database_id, key.parts.as_slice()) {
        (CheckpointEngine::Kv, 0, [collection]) => Some((key.tenant_id, collection.clone())),
        _ => None,
    }
}

#[cfg(test)]
#[path = "paths_tests.rs"]
mod tests;
