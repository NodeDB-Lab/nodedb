// SPDX-License-Identifier: BUSL-1.1

//! Directory naming for one array's store, and the key file inside it.
//!
//! An array name has no length bound that fits a path component, so the
//! directory is named by a hash: the first 128 bits of SHA-256 over the encoded
//! array id, hex-encoded. The full id is stored in the directory's `KEY` file.
//! Opening, rekeying and purging check it, so a directory that belongs to
//! another array is refused, never used.

use std::path::{Path, PathBuf};

use nodedb_array::types::ArrayId;
use nodedb_types::{DatabaseId, TenantId};

use super::engine::{ArrayEngineError, ArrayEngineResult};

/// File inside an array directory that stores the array id.
pub const ARRAY_KEY_FILE: &str = "KEY";

/// `[database u64 LE][tenant u64 LE][name utf-8]`.
fn encode_key(id: &ArrayId) -> Vec<u8> {
    let mut out = Vec::with_capacity(16 + id.name.len());
    out.extend_from_slice(&id.database_id.as_u64().to_le_bytes());
    out.extend_from_slice(&id.tenant_id.as_u64().to_le_bytes());
    out.extend_from_slice(id.name.as_bytes());
    out
}

fn decode_key(bytes: &[u8]) -> Option<ArrayId> {
    if bytes.len() < 16 {
        return None;
    }
    let (db, rest) = bytes.split_at(8);
    let (tid, name) = rest.split_at(8);
    let mut db_buf = [0u8; 8];
    db_buf.copy_from_slice(db);
    let mut tid_buf = [0u8; 8];
    tid_buf.copy_from_slice(tid);
    let name = std::str::from_utf8(name).ok()?;
    Some(ArrayId::in_database(
        TenantId::new(u64::from_le_bytes(tid_buf)),
        DatabaseId::new(u64::from_le_bytes(db_buf)),
        name,
    ))
}

/// The store directory for one array:
/// `{root}/arrays/d{db}/t{tid}/{hash(id)}`, a fixed-length last component.
pub fn array_dir(root: &Path, id: &ArrayId) -> PathBuf {
    root.join("arrays")
        .join(format!("d{}", id.database_id.as_u64()))
        .join(format!("t{}", id.tenant_id.as_u64()))
        .join(nodedb_types::hashed_file_stem(&encode_key(id)))
}

/// The drop tombstone a staged DROP renames `dir` to: `.{name}.drop-pending`
/// beside it. Its `KEY` file moves with it.
pub(super) fn drop_tombstone_dir(dir: &Path) -> PathBuf {
    let name = dir.file_name().unwrap_or_default().to_string_lossy();
    dir.with_file_name(format!(".{name}.drop-pending"))
}

/// The array id stored in `dir`, or `None` when the directory has no `KEY`.
pub(super) fn read_dir_key(dir: &Path) -> ArrayEngineResult<Option<ArrayId>> {
    let path = dir.join(ARRAY_KEY_FILE);
    if !path.exists() {
        return Ok(None);
    }
    let raw =
        nodedb_wal::segment::read_checkpoint_key(&path).map_err(|e| ArrayEngineError::Io {
            detail: format!("read array key {path:?}: {e}"),
        })?;
    decode_key(&raw)
        .map(Some)
        .ok_or_else(|| ArrayEngineError::Io {
            detail: format!("array key {path:?} does not decode"),
        })
}

/// Fail when `dir` stores an array id other than `id`. A directory with no
/// `KEY` passes.
pub(super) fn check_dir_key(dir: &Path, id: &ArrayId) -> ArrayEngineResult<()> {
    match read_dir_key(dir)? {
        Some(stored) if stored != *id => Err(ArrayEngineError::Io {
            detail: format!("array directory {dir:?} holds array {stored:?}, expected {id:?}"),
        }),
        _ => Ok(()),
    }
}

/// Write `id` as the `KEY` of `dir`, replacing any key already there.
pub(super) fn write_dir_key(dir: &Path, id: &ArrayId) -> ArrayEngineResult<()> {
    std::fs::create_dir_all(dir).map_err(|e| ArrayEngineError::Io {
        detail: format!("mkdir {dir:?}: {e}"),
    })?;
    nodedb_wal::segment::write_checkpoint_keyed(dir, ARRAY_KEY_FILE, &encode_key(id), &[]).map_err(
        |e| ArrayEngineError::Io {
            detail: format!("write array key in {dir:?}: {e}"),
        },
    )
}

/// Bind `dir` to `id` before a store opens in it: refuse a directory that
/// stores another id, and write the key when it has none.
pub(super) fn bind_array_dir(dir: &Path, id: &ArrayId) -> ArrayEngineResult<()> {
    match read_dir_key(dir)? {
        Some(stored) if stored == *id => Ok(()),
        Some(stored) => Err(ArrayEngineError::Io {
            detail: format!("array directory {dir:?} holds array {stored:?}, expected {id:?}"),
        }),
        None => write_dir_key(dir, id),
    }
}

#[cfg(test)]
#[path = "store_dir_tests.rs"]
mod tests;
