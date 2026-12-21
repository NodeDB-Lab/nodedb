// SPDX-License-Identifier: BUSL-1.1

//! The merge rule of restored ended versions into a key's stored versions.
//!
//! A key's versions are a set keyed by `sys_from`, and their intervals never
//! overlap: the live row covers `[sys_from, ∞)` and each ended version its
//! `[sys_from, sys_to)`. A restored ended version merges when its interval
//! overlaps no stored interval and no other restored one. A restored
//! version equal to the stored version at the same `sys_from` is that
//! version again (a re-restore) and installs nothing. Any other overlap
//! refuses the whole restore, and nothing is written.

use super::KvEngine;
use crate::engine::kv::engine_helpers::table_key;
use crate::engine::kv::history::HistoryVersion;

/// A restored ended version of a KV key overlaps a version the key stores,
/// or another restored version, and is not the same version.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "KV restore into '{collection}' refused: key {key} gets the ended version \
     [{restored_from}, {restored_to}), which overlaps the version [{held_from}, {held_to}) it \
     holds; a key's versions never overlap, so restore into a key whose history does not \
     overlap the backup's, or remove the key first"
)]
pub struct KvHistoryOverlap {
    pub collection: String,
    /// The key, as lossy UTF-8.
    pub key: String,
    pub restored_from: i64,
    pub restored_to: i64,
    pub held_from: i64,
    /// `i64::MAX` for the live row, which no version ends yet.
    pub held_to: i64,
}

/// Whether `[a_from, a_to)` and `[b_from, b_to)` share an ordinal.
fn overlaps(a_from: i64, a_to: i64, b_from: i64, b_to: i64) -> bool {
    a_from < b_to && b_from < a_to
}

impl KvEngine {
    /// The restored ended versions of `key` that the merge installs: every
    /// version of `versions` the key does not already store. `Err` when one
    /// overlaps a stored or another restored version, and is not the stored
    /// version at its `sys_from`. Reads only.
    pub fn merge_key_history(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        versions: Vec<HistoryVersion>,
    ) -> Result<Vec<HistoryVersion>, KvHistoryOverlap> {
        let tkey = table_key(database_id, tenant_id, collection);
        let table = if self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            self.tables.get(&tkey)
        } else {
            None
        };
        let held: &[HistoryVersion] = table.map_or(&[], |t| t.history().versions_of(key));
        let live = table
            .and_then(|t| t.find_entry(key))
            .map(|entry| entry.sys_from);
        let refuse = |restored: &HistoryVersion, held_from: i64, held_to: i64| KvHistoryOverlap {
            collection: collection.to_owned(),
            key: String::from_utf8_lossy(key).into_owned(),
            restored_from: restored.sys_from,
            restored_to: restored.sys_to,
            held_from,
            held_to,
        };

        let mut fresh: Vec<HistoryVersion> = Vec::with_capacity(versions.len());
        for version in versions {
            // A zero-width version is visible at no ordinal: the store never
            // keeps one.
            if version.sys_to <= version.sys_from {
                continue;
            }
            if let Some(same) = held.iter().find(|h| h.sys_from == version.sys_from) {
                if *same == version {
                    continue;
                }
                return Err(refuse(&version, same.sys_from, same.sys_to));
            }
            if let Some(clash) = held
                .iter()
                .find(|h| overlaps(version.sys_from, version.sys_to, h.sys_from, h.sys_to))
            {
                return Err(refuse(&version, clash.sys_from, clash.sys_to));
            }
            if let Some(start) = live
                && overlaps(version.sys_from, version.sys_to, start, i64::MAX)
            {
                return Err(refuse(&version, start, i64::MAX));
            }
            if let Some(clash) = fresh
                .iter()
                .find(|f| overlaps(version.sys_from, version.sys_to, f.sys_from, f.sys_to))
            {
                return Err(refuse(&version, clash.sys_from, clash.sys_to));
            }
            fresh.push(version);
        }
        Ok(fresh)
    }
}

#[cfg(test)]
#[path = "history_merge_tests.rs"]
mod tests;
