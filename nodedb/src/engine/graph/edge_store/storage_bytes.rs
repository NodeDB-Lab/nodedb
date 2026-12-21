// SPDX-License-Identifier: BUSL-1.1

//! The stored-bytes counter of the edge store file.
//!
//! The counted tables are the per-version edge tables, keyed by
//! `(database_id, tenant_id, "{collection}\x00…")`:
//!
//! - `edges`: every forward edge version, tombstones and erasures included;
//! - `reverse_edges`: the reverse mirror of each forward version;
//! - `edge_applied`: the applied ordinal of a version stamped at another
//!   ordinal.
//!
//! Each row counts under the edge collection its key leads with and the
//! endpoint homes of its edge (see [`super::home_bytes`]). A key counts 16 bytes for
//! `(database_id, tenant_id)` plus the UTF-8 length of its composite. An
//! `edges` or `reverse_edges` value counts its length, an `edge_applied`
//! value 8.
//!
//! Summary and marker tables do not count: `graph_stats` holds counters and
//! `edge_cuts` holds TRUNCATE markers. Node-scoped tables carry no
//! collection and do not count: `node_surrogates`, `node_label_versions`
//! and `node_label_lsn`.

use redb::{AccessGuard, KeyRange, Table};

use super::home_bytes::{
    EdgeHomes, EdgeStorageBytesRow, EdgeStorageDelta, edge_storage_bytes_snapshot,
    retire_edge_storage_bytes,
};
use super::store::{EdgeStore, redb_err};
use crate::engine::storage_bytes::DroppedScope;
use crate::types::VShardId;

/// The edge store file's name in counter errors and reports.
pub(super) const EDGE_COUNTER: &str = "graph";

/// Key bytes of `(database_id, tenant_id)`.
const SCOPE_BYTES: usize = 16;

/// A key of a counted edge table.
pub(super) type EdgeKey<'a> = (u64, u64, &'a str);

/// The edge collection a counted composite key leads with, and the
/// endpoint homes of its edge.
///
/// A forward key leads `collection, src, label, dst` and a reverse key
/// `collection, dst, label, src`. The home pair is the same either way.
pub(super) fn edge_scope_of(composite: &str) -> crate::Result<(&str, EdgeHomes)> {
    let mut parts = composite.splitn(5, '\x00');
    let collection = parts.next();
    let first = parts.next();
    let _label = parts.next();
    let second = parts.next();
    match (collection, first, second) {
        (Some(collection), Some(first), Some(second)) => {
            let home = |node: &str| VShardId::from_key(node.as_bytes()).as_u32();
            Ok((collection, EdgeHomes::of(home(first), home(second))))
        }
        _ => Err(crate::Error::Storage {
            engine: EDGE_COUNTER.into(),
            detail: format!("edge key names no collection and endpoints: {composite:?}"),
        }),
    }
}

/// The value bytes a counted edge table's row holds.
pub(super) trait StoredLen: redb::Value + Sized + 'static {
    fn stored_len(guard: &AccessGuard<'_, Self>) -> usize;
}

impl StoredLen for &'static [u8] {
    fn stored_len(guard: &AccessGuard<'_, Self>) -> usize {
        guard.value().len()
    }
}

impl StoredLen for i64 {
    fn stored_len(_: &AccessGuard<'_, Self>) -> usize {
        std::mem::size_of::<i64>()
    }
}

/// Record in `delta` a row of `key` holding `value_len` value bytes, as
/// stored when `stored`, as removed otherwise.
pub(super) fn record_row(
    delta: &mut EdgeStorageDelta,
    (db, tid, composite): EdgeKey<'_>,
    value_len: usize,
    stored: bool,
) -> crate::Result<()> {
    let (collection, homes) = edge_scope_of(composite)?;
    let key_len = SCOPE_BYTES + composite.len();
    delta.row((db, tid, collection), homes, key_len, value_len, stored);
    Ok(())
}

/// Insert `value` under `key` into `edges` or `reverse_edges`, record the
/// bytes it adds in `delta`, and return `keep` of the value the key held.
fn insert_edge_with<T>(
    table: &mut Table<'_, (u64, u64, &'static str), &'static [u8]>,
    key: EdgeKey<'_>,
    value: &[u8],
    delta: &mut EdgeStorageDelta,
    what: &'static str,
    keep: impl FnOnce(&[u8]) -> T,
) -> crate::Result<Option<T>> {
    let prior = table
        .insert(key, value)
        .map_err(|e| redb_err(what, e))?
        .map(|old| (old.value().len(), keep(old.value())));
    let (db, tid, composite) = key;
    let (collection, homes) = edge_scope_of(composite)?;
    let key_len = SCOPE_BYTES + composite.len();
    let scope = (db, tid, collection);
    match prior {
        Some((old_len, kept)) => {
            delta.row(scope, homes, key_len, old_len, false);
            delta.row(scope, homes, key_len, value.len(), true);
            Ok(Some(kept))
        }
        None => {
            delta.row(scope, homes, key_len, value.len(), true);
            Ok(None)
        }
    }
}

/// Insert `value` under `key` into `edges` or `reverse_edges`, and record
/// the bytes it adds in `delta`.
pub(super) fn insert_edge_row(
    table: &mut Table<'_, (u64, u64, &'static str), &'static [u8]>,
    key: EdgeKey<'_>,
    value: &[u8],
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<()> {
    insert_edge_with(table, key, value, delta, what, |_| ()).map(drop)
}

/// [`insert_edge_row`], returning the value the key held before.
pub(super) fn replace_edge_row(
    table: &mut Table<'_, (u64, u64, &'static str), &'static [u8]>,
    key: EdgeKey<'_>,
    value: &[u8],
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<Option<Vec<u8>>> {
    insert_edge_with(table, key, value, delta, what, <[u8]>::to_vec)
}

/// Remove `key` from `edges` or `reverse_edges`, record the bytes it held in
/// `delta`, and return `keep` of the value it held.
fn remove_edge_with<T>(
    table: &mut Table<'_, (u64, u64, &'static str), &'static [u8]>,
    key: EdgeKey<'_>,
    delta: &mut EdgeStorageDelta,
    what: &'static str,
    keep: impl FnOnce(&[u8]) -> T,
) -> crate::Result<Option<T>> {
    let prior = table
        .remove(key)
        .map_err(|e| redb_err(what, e))?
        .map(|old| (old.value().len(), keep(old.value())));
    match prior {
        Some((old_len, kept)) => {
            record_row(delta, key, old_len, false)?;
            Ok(Some(kept))
        }
        None => Ok(None),
    }
}

/// Remove `key` from `edges` or `reverse_edges`, and record the bytes it
/// held in `delta`.
pub(super) fn remove_edge_row(
    table: &mut Table<'_, (u64, u64, &'static str), &'static [u8]>,
    key: EdgeKey<'_>,
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<()> {
    remove_edge_with(table, key, delta, what, |_| ()).map(drop)
}

/// [`remove_edge_row`], returning the value the key held.
pub(super) fn take_edge_row(
    table: &mut Table<'_, (u64, u64, &'static str), &'static [u8]>,
    key: EdgeKey<'_>,
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<Option<Vec<u8>>> {
    remove_edge_with(table, key, delta, what, <[u8]>::to_vec)
}

/// Insert `applied` under `key` into `edge_applied`, and record the bytes
/// it adds in `delta`. Returns the ordinal the key held before.
pub(super) fn insert_applied_row(
    table: &mut Table<'_, (u64, u64, &'static str), i64>,
    key: EdgeKey<'_>,
    applied: i64,
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<Option<i64>> {
    let prior = table
        .insert(key, applied)
        .map_err(|e| redb_err(what, e))?
        .map(|old| old.value());
    if prior.is_none() {
        record_row(delta, key, std::mem::size_of::<i64>(), true)?;
    }
    Ok(prior)
}

/// Remove `key` from `edge_applied`, and record the bytes it held in
/// `delta`. Returns the ordinal it held.
pub(super) fn remove_applied_row(
    table: &mut Table<'_, (u64, u64, &'static str), i64>,
    key: EdgeKey<'_>,
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<Option<i64>> {
    let prior = table
        .remove(key)
        .map_err(|e| redb_err(what, e))?
        .map(|old| old.value());
    if prior.is_some() {
        record_row(delta, key, std::mem::size_of::<i64>(), false)?;
    }
    Ok(prior)
}

/// A [`drain_counted`] filter that takes every row of its range.
pub(super) fn every_row(_: EdgeKey<'_>) -> bool {
    true
}

/// Remove every entry of a counted table inside `range` that `takes`
/// accepts, recording the bytes each held in `delta`. Returns how many went.
///
/// One pass: `extract_from_if` yields each entry and removes it as it is
/// read. `what` names the drained table in the error of a purge that fails
/// partway.
pub(super) fn drain_counted<V: StoredLen>(
    table: &mut Table<'_, (u64, u64, &'static str), V>,
    range: impl KeyRange<(u64, u64, &'static str)>,
    mut takes: impl FnMut(EdgeKey<'_>) -> bool,
    delta: &mut EdgeStorageDelta,
    what: &'static str,
) -> crate::Result<usize> {
    let mut removed = 0usize;
    let drained = table
        .extract_from_if(range, |key, _| takes(key))
        .map_err(|e| redb_err(what, e))?;
    for entry in drained {
        let (key, value) = entry.map_err(|e| redb_err(what, e))?;
        record_row(delta, key.value(), V::stored_len(&value), false)?;
        removed += 1;
    }
    Ok(removed)
}

impl EdgeStore {
    /// Every edge collection's stored bytes in this file's counted tables,
    /// one row per collection and endpoint home pair holding bytes. Cost is
    /// the number of counter rows.
    pub fn storage_bytes_snapshot(&self) -> crate::Result<Vec<EdgeStorageBytesRow>> {
        edge_storage_bytes_snapshot(&self.db, EDGE_COUNTER)
    }
}

/// Remove the counter rows of `scope` inside `txn`, once its counted edge
/// rows are all dropped in the same transaction.
pub(super) fn retire_edge_bytes(
    txn: &redb::WriteTransaction,
    scope: DroppedScope<'_>,
) -> crate::Result<usize> {
    retire_edge_storage_bytes(txn, EDGE_COUNTER, scope)
}

#[cfg(test)]
#[path = "storage_bytes_tests.rs"]
mod tests;
