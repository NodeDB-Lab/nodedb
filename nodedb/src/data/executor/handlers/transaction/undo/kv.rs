// SPDX-License-Identifier: BUSL-1.1

//! KV undo entry application logic.

use super::{UndoEntry, UndoError};
use crate::data::executor::core_loop::CoreLoop;

fn kv_key<'a>(
    did: u64,
    tid: u64,
    collection: &'a str,
    key: &'a [u8],
) -> crate::engine::kv::KvKeyRef<'a> {
    crate::engine::kv::KvKeyRef {
        database_id: did,
        tenant_id: tid,
        collection,
        key,
    }
}

impl CoreLoop {
    pub(super) fn apply_undo_kv(
        &mut self,
        did: u64,
        tid: u64,
        entry_index: usize,
        entry: UndoEntry,
    ) -> Result<(), UndoError> {
        match entry {
            UndoEntry::KvPut {
                collection,
                key,
                prior,
            } => self
                .kv_engine
                .restore_key_version(kv_key(did, tid, &collection, &key), prior.as_ref())
                .map_err(|e| UndoError::failed(entry_index, "reversing a KV write", e)),
            UndoEntry::KvDelete {
                collection,
                key,
                prior,
            } => self
                .kv_engine
                .restore_key_version(kv_key(did, tid, &collection, &key), Some(&prior))
                .map_err(|e| UndoError::failed(entry_index, "reversing a KV delete", e)),
            UndoEntry::KvTruncate { collection, rows } => {
                // Every write after the truncate was reversed first, so the
                // collection holds what the truncate left: no live row, and
                // one ended version per row it removed.
                for row in rows {
                    let image = crate::engine::kv::KvEntryImage {
                        value: row.value,
                        expire_at_ms: row.expire_at_ms,
                        surrogate: row.surrogate,
                        sys_from: row.sys_from,
                    };
                    self.kv_engine
                        .restore_key_version(kv_key(did, tid, &collection, &row.key), Some(&image))
                        .map_err(|e| {
                            UndoError::failed(
                                entry_index,
                                format!("restoring a truncated KV row of '{collection}'"),
                                e,
                            )
                        })?;
                }
                Ok(())
            }
            UndoEntry::KvHistory {
                collection,
                key,
                prior,
            } => self
                .kv_engine
                .replace_key_history(did, tid, &collection, &key, prior)
                .map_err(|e| UndoError::failed(entry_index, "restoring prior KV history", e)),
            _ => Err(UndoError::mismatch(
                entry_index,
                "apply_undo_kv called with non-kv entry",
            )),
        }
    }
}

#[cfg(test)]
#[path = "kv_tests.rs"]
mod tests;
