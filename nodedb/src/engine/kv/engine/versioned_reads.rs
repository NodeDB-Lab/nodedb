// SPDX-License-Identifier: BUSL-1.1

//! KV reads at a [`SystemTimeScope`], and the purge of ended versions.
//!
//! `Current` reads take the unchanged current path: one probe per point
//! read. `AsOf` and `Pinned` read the version visible at the scope's
//! ordinal. `AllVersions` lists every version of every row.

use std::convert::Infallible;

use nodedb_types::{Surrogate, SystemTimeScope, ordinal_to_ms};

use super::KvEngine;
use crate::engine::kv::engine_helpers::table_key;
use crate::engine::kv::hash_table::VersionedRow;

/// One version of one KV row, owned.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KvVersionRow {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub surrogate: Surrogate,
    /// Ordinal of the write that set this version.
    pub sys_from: i64,
    /// Ordinal of the write or delete that ended it, `None` for the live one.
    pub sys_to: Option<i64>,
    /// Absolute expiry instant in ms the version holds, `0` for none.
    pub expire_at_ms: u64,
}

impl From<VersionedRow<'_>> for KvVersionRow {
    fn from(row: VersionedRow<'_>) -> Self {
        Self {
            key: row.key.to_vec(),
            value: row.value.to_vec(),
            surrogate: row.surrogate,
            sys_from: row.sys_from,
            sys_to: row.sys_to,
            expire_at_ms: row.expire_at_ms,
        }
    }
}

/// Parameters for [`KvEngine::scan_at`].
#[derive(Debug, Clone, Copy)]
pub struct KvVersionedScan<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    /// The 8-byte big-endian position of the next row, empty to start.
    pub cursor: &'a [u8],
    pub count: usize,
    /// Wall time a `Current` scan judges expiry against.
    pub now_ms: u64,
    pub match_pattern: Option<&'a str>,
    /// `Some(c)` hides rows whose surrogate is above `c`.
    pub surrogate_ceiling: Option<u32>,
    pub system_time: SystemTimeScope,
}

/// The wall-clock millisecond a read at ordinal `at` judges expiry against.
fn wall_ms_at(at: i64) -> u64 {
    u64::try_from(ordinal_to_ms(at)).unwrap_or(0)
}

impl KvEngine {
    /// GET at `scope`: the value and surrogate of `key` visible at the
    /// scope's cut. `Current` and `AllVersions` read the newest version.
    pub fn get_at(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        scope: SystemTimeScope,
        now_ms: u64,
    ) -> Option<(Vec<u8>, Surrogate)> {
        match scope.as_of_ordinal() {
            None => self.get_with_surrogate(database_id, tenant_id, collection, key, now_ms),
            Some(at) => {
                let tkey = table_key(database_id, tenant_id, collection);
                if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
                    return None;
                }
                self.tables
                    .get(&tkey)?
                    .get_at(key, at, wall_ms_at(at))
                    .map(|row| (row.value.to_vec(), row.surrogate))
            }
        }
    }

    /// The version of `key` a read at `scope` sees, with its stamps.
    /// `Current` and `AllVersions` read the live row, expiry judged at
    /// `now_ms`. `None` when the read sees no row.
    pub fn version_of_key(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        scope: SystemTimeScope,
        now_ms: u64,
    ) -> Option<KvVersionRow> {
        let (at, wall_ms) = match scope.as_of_ordinal() {
            Some(at) => (at, wall_ms_at(at)),
            None => (i64::MAX, now_ms),
        };
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return None;
        }
        self.tables
            .get(&tkey)?
            .get_at(key, at, wall_ms)
            .map(KvVersionRow::from)
    }

    /// SCAN at `params.system_time`. A point-in-time scope answers every row
    /// visible at the cut. `AllVersions` answers every version of every row,
    /// oldest first per key. `Current` answers every live row. Returns the
    /// page and the cursor of the next page, empty when the scan is done.
    pub fn scan_at(&self, params: KvVersionedScan<'_>) -> (Vec<KvVersionRow>, Vec<u8>) {
        let mut page = Vec::new();
        let next = self.scan_at_visit(params, |row| -> Result<bool, Infallible> {
            page.push(KvVersionRow::from(*row));
            Ok(true)
        });
        match next {
            Ok(next_cursor) => (page, next_cursor),
            Err(never) => match never {},
        }
    }

    /// Visit the rows [`Self::scan_at`] reads, one at a time, and stop once
    /// `f` keeps `params.count` of them.
    ///
    /// `f(row)` answers whether it keeps the row. A refused row does not
    /// count toward `params.count`. A row above `params.surrogate_ceiling`
    /// never reaches `f`. Returns the cursor of the next page, empty when the
    /// walk is done. An `Err` from `f` stops the walk and comes back unchanged.
    pub fn scan_at_visit<E, F>(&self, params: KvVersionedScan<'_>, mut f: F) -> Result<Vec<u8>, E>
    where
        F: FnMut(&VersionedRow<'_>) -> Result<bool, E>,
    {
        let KvVersionedScan {
            database_id,
            tenant_id,
            collection,
            cursor,
            count,
            now_ms,
            match_pattern,
            surrogate_ceiling,
            system_time,
        } = params;
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return Ok(Vec::new());
        }
        let Some(table) = self.tables.get(&tkey) else {
            return Ok(Vec::new());
        };
        let rows = match system_time {
            SystemTimeScope::AllVersions => table.all_versions(match_pattern),
            SystemTimeScope::Current => table.rows_at(i64::MAX, now_ms, match_pattern),
            SystemTimeScope::AsOf(_)
            | SystemTimeScope::Pinned { .. }
            | SystemTimeScope::TxnSnapshot { .. } => {
                let at = system_time.as_of_ordinal().unwrap_or(i64::MAX);
                table.rows_at(at, wall_ms_at(at), match_pattern)
            }
        };
        let start = <[u8; 8]>::try_from(cursor)
            .map(u64::from_be_bytes)
            .map_or(0, |pos| usize::try_from(pos).unwrap_or(usize::MAX))
            .min(rows.len());
        let visible = |row: &VersionedRow<'_>| {
            surrogate_ceiling.is_none_or(|ceiling| row.surrogate.as_u32() <= ceiling)
        };
        let mut kept = 0usize;
        let mut next = rows.len();
        for (pos, row) in rows.iter().enumerate().skip(start) {
            if kept >= count {
                next = pos;
                break;
            }
            if visible(row) && f(row)? {
                kept += 1;
            }
        }
        Ok(if next < rows.len() {
            (next as u64).to_be_bytes().to_vec()
        } else {
            Vec::new()
        })
    }

    /// Every `(key, value)` row of `collection` a read at ordinal `at` sees,
    /// expiry judged at the cut's wall time. The rows a sorted index or an
    /// aggregate at the cut works over.
    pub fn collection_rows_at(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        at: i64,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return Vec::new();
        }
        self.tables.get(&tkey).map_or_else(Vec::new, |table| {
            table
                .rows_at(at, wall_ms_at(at), None)
                .into_iter()
                .map(|row| (row.key.to_vec(), row.value.to_vec()))
                .collect()
        })
    }

    /// Whether this core holds a table for `collection`: a KV collection
    /// with at least one stored version, live or ended.
    pub fn has_collection(&self, database_id: u64, tenant_id: u64, collection: &str) -> bool {
        let tkey = table_key(database_id, tenant_id, collection);
        self.table_identity_matches(tkey, database_id, tenant_id, collection)
            && self.tables.contains_key(&tkey)
    }

    /// The wall-clock millisecond a read at ordinal `at` judges expiry
    /// against.
    pub fn cut_wall_ms(at: i64) -> u64 {
        wall_ms_at(at)
    }

    /// Remove every ended version of `(database_id, tenant_id, collection)`
    /// whose successor or delete starts at or below `horizon`. The version
    /// visible at `horizon` stays, live or ended. A key deleted at or below
    /// `horizon` leaves entirely. Returns the number of versions removed.
    pub fn purge_kv_versions_below(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        horizon: i64,
    ) -> usize {
        let tkey = table_key(database_id, tenant_id, collection);
        self.purge_table_versions_below(tkey, horizon)
    }

    /// [`Self::purge_kv_versions_below`] over every table on this core, each at
    /// `horizon_of` its database.
    pub fn purge_all_kv_versions_below(&mut self, horizon_of: impl Fn(u64) -> i64) -> usize {
        let tables: Vec<u64> = self.tables.keys().copied().collect();
        tables
            .into_iter()
            .map(|tkey| {
                // Every table registers its identity before it exists. A table with no
                // database has no horizon to judge it by, so it keeps its versions.
                let Some(database_id) = self.hash_to_database.get(&tkey).copied() else {
                    return 0;
                };
                self.purge_table_versions_below(tkey, horizon_of(database_id.as_u64()))
            })
            .sum()
    }

    fn purge_table_versions_below(&mut self, tkey: u64, horizon: i64) -> usize {
        let Some(table) = self.tables.get_mut(&tkey) else {
            return 0;
        };
        let removed = table.purge_versions_below(horizon);
        if removed > 0 {
            self.recharge_table(tkey);
        }
        removed
    }
}

#[cfg(test)]
#[path = "versioned_reads_tests.rs"]
mod tests;
