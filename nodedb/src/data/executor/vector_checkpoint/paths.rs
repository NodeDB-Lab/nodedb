// SPDX-License-Identifier: BUSL-1.1

//! Filesystem naming for vector checkpoints: directories, generation
//! directories, and the per-index checkpoint key.
//!
//! The write path, the load path, and reclaim all build every path through
//! these helpers so the three can never drift. A path divergence between writer
//! and reader is silent, and its symptom is indistinguishable from data loss.

use nodedb_types::DatabaseId;

use crate::data::executor::checkpoint_key::{CheckpointEngine, CheckpointKey};
use crate::types::TenantId;

/// Filename of the manifest that names the live generation.
pub(crate) const VECTOR_CKPT_MANIFEST: &str = "MANIFEST";

/// Canonical path for a core's vector checkpoint directory.
///
/// The per-core subdir is required because `data_dir` is shared across all TPC
/// cores; without it a flat directory made every core load every collection's
/// index. It also means the loader needs no core-ownership filter — a core only
/// ever sees its own indexes.
pub(crate) fn vector_ckpt_dir(data_dir: &std::path::Path, core_id: usize) -> std::path::PathBuf {
    data_dir.join("vector-ckpt").join(format!("core-{core_id}"))
}

/// Directory holding one generation's per-index files.
pub(crate) fn vector_ckpt_gen_dir(
    ckpt_dir: &std::path::Path,
    generation: u64,
) -> std::path::PathBuf {
    ckpt_dir.join(format!("gen-{generation}"))
}

/// The checkpoint key for one index: `coll_key` is `{collection}` for the
/// default index and `{collection}:{field}` for a named-field one.
///
/// The single authority on the key, shared with reclaim so a DROP can never
/// miss a file the write path produced. The file name is a fixed-length hash
/// of this key, so no collection or field name length can overflow it.
pub(crate) fn vector_ckpt_key(db: u64, tid: u64, coll_key: &str) -> CheckpointKey {
    CheckpointKey::new(
        CheckpointEngine::Vector,
        db,
        tid,
        vec![coll_key.to_string()],
    )
}

/// The `(DatabaseId, TenantId, coll_key)` map key a stored vector checkpoint
/// key restores under, or `None` when the key is not a vector key.
pub(crate) fn vector_map_key(key: &CheckpointKey) -> Option<(DatabaseId, TenantId, String)> {
    match (key.engine, key.parts.as_slice()) {
        (CheckpointEngine::Vector, [coll_key]) => Some((
            DatabaseId::new(key.database_id),
            TenantId::new(key.tenant_id),
            coll_key.clone(),
        )),
        _ => None,
    }
}

/// Parse a `"{db}:{tid}:{coll_key}"` string (the in-memory `BuildComplete.key`
/// form, produced by `vector_build_key`) back into the
/// `(DatabaseId, TenantId, String)` tuple map key.
///
/// Returns `None` when the string is not in that format — i.e. it does not have
/// at least three `:`-separated components whose first two parse as `u64`
/// (db, tid). `coll_key` is the verbatim remainder and may itself contain `:`
/// (e.g. `collection:field`).
pub(super) fn parse_build_key(s: &str) -> Option<(DatabaseId, TenantId, String)> {
    let mut it = s.splitn(3, ':');
    let db_str = it.next()?;
    let tid_str = it.next()?;
    let coll_key = it.next()?;
    let db = db_str.parse::<u64>().ok()?;
    let tid = tid_str.parse::<u64>().ok()?;
    Some((
        DatabaseId::new(db),
        TenantId::new(tid),
        coll_key.to_string(),
    ))
}

#[cfg(test)]
#[path = "paths_tests.rs"]
mod tests;
