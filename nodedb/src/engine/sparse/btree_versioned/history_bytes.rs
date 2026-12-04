// SPDX-License-Identifier: BUSL-1.1

//! Stored-bytes and reclaimable-history counters of the versioned document
//! and index tables.
//!
//! Every document collection keeps every row version and index entry version
//! until purge. Reclaimable history — superseded versions, tombstones, GDPR
//! erasures, and versioned index history freed by `PurgeVersionsBelow`,
//! `Truncate`, or `Drop` — is tracked separately from current live rows:
//!
//! - `STORAGE_BYTES` tracks all stored bytes (live rows plus history).
//! - `DOCUMENT_HISTORY_BYTES` is keyed by `"{database_id}:{tenant}:{coll}"`
//!   (or legacy `"{database_id}:{tenant}"`) and tracks only reclaimable history
//!   so `MemoryGovernor` charges reclaimable memory without counting live
//!   on-disk rows.

use redb::{ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};

use super::value::TAG_LIVE;
use crate::engine::sparse::btree::storage_bytes::SPARSE_COUNTER;
use crate::engine::sparse::btree::{SparseEngine, redb_err};
use crate::engine::storage_bytes::{StorageDelta, row_bytes};

/// The per-collection history counter name in underflow reports.
const HISTORY_COUNTER: &str = "sparse.document_history";

/// `"{database_id}:{tenant}:{coll}"` (or legacy `"{database_id}:{tenant}"`) →
/// reclaimable versioned document and index bytes held by history entries.
pub(crate) const DOCUMENT_HISTORY_BYTES: TableDefinition<&str, u64> =
    TableDefinition::new("document_history_bytes");

/// Signed total and reclaimable byte deltas collected during a versioned write.
#[derive(Debug, Default)]
pub(in crate::engine::sparse) struct VersionedDelta {
    pub(crate) total: StorageDelta,
    pub(crate) reclaimable: StorageDelta,
}

fn collection_key(database_id: u64, tenant: u64, coll: &str) -> String {
    format!("{database_id}:{tenant}:{coll}")
}

fn tenant_key(database_id: u64, tenant: u64) -> String {
    format!("{database_id}:{tenant}")
}

/// Parse a `DOCUMENT_HISTORY_BYTES` counter key into `(database_id, tenant, collection)`.
/// Legacy `"{db}:{tenant}"` rows return `collection = None`.
fn parse_history_key(key: &str) -> Option<(u64, u64, Option<&str>)> {
    let mut parts = key.splitn(3, ':');
    let database_id = parts.next()?.parse().ok()?;
    let tenant = parts.next()?.parse().ok()?;
    let coll = parts.next().filter(|s| !s.is_empty());
    Some((database_id, tenant, coll))
}

/// The `(database_id, tenant, collection)` a versioned table key names: its
/// first three `:`-separated fields. A collection name holds no `:`.
pub(in crate::engine::sparse) fn key_scope(key: &str) -> Option<(u64, u64, &str)> {
    let mut parts = key.splitn(4, ':');
    let database_id = parts.next()?.parse().ok()?;
    let tenant = parts.next()?.parse().ok()?;
    let collection = parts.next()?;
    parts.next()?;
    Some((database_id, tenant, collection))
}

fn scope_of(key: &str) -> crate::Result<(u64, u64, &str)> {
    key_scope(key).ok_or_else(|| crate::Error::Storage {
        engine: "sparse".into(),
        detail: format!("versioned key names no collection: {key:?}"),
    })
}

fn entity_base(key: &str) -> crate::Result<&str> {
    key.rsplit_once('\x00')
        .map(|(base, _)| base)
        .ok_or_else(|| crate::Error::Storage {
            engine: "sparse".into(),
            detail: format!("versioned key lacks NUL separator: {key:?}"),
        })
}

/// Byte footprint (`key + value`) of the newest entry of `base` if it is live
/// (`TAG_LIVE`), else `0`. Live current entries reside on disk via redb mmap and
/// are excluded from reclaimable history.
fn newest_live_bytes<T: ReadableTable<&'static str, &'static [u8]>>(
    table: &T,
    base: &str,
) -> crate::Result<usize> {
    let lo = format!("{base}\x00");
    let hi = format!("{base}\x01");
    let mut range = table
        .range(lo.as_str()..hi.as_str())
        .map_err(|e| redb_err("range entity", e))?;
    match range.next_back() {
        Some(entry) => {
            let (k, v) = entry.map_err(|e| redb_err("entry live check", e))?;
            let val = v.value();
            if val.first().copied() == Some(TAG_LIVE) {
                Ok(k.value().len().saturating_add(val.len()))
            } else {
                Ok(0)
            }
        }
        None => Ok(0),
    }
}

fn signed_len(bytes: usize) -> i64 {
    i64::try_from(bytes).unwrap_or(i64::MAX)
}

fn write_counter(
    table: &mut redb::Table<'_, &'static str, u64>,
    key: &str,
    next: u64,
) -> crate::Result<()> {
    if next == 0 {
        table
            .remove(key)
            .map_err(|e| redb_err("clear history bytes", e))?;
    } else {
        table
            .insert(key, next)
            .map_err(|e| redb_err("write history bytes", e))?;
    }
    Ok(())
}

/// Add `delta` bytes to the counter of `(database_id, tenant, collection)` inside `txn`.
/// Negative overflow absorbs from any legacy `"{db}:{tenant}"` row before reporting underflow.
fn adjust_collection_history_bytes(
    txn: &WriteTransaction,
    database_id: u64,
    tenant: u64,
    collection: &str,
    delta: i64,
) -> crate::Result<()> {
    if delta == 0 {
        return Ok(());
    }
    let key = collection_key(database_id, tenant, collection);
    let mut table = txn
        .open_table(DOCUMENT_HISTORY_BYTES)
        .map_err(|e| redb_err("open history bytes", e))?;
    let current = table
        .get(key.as_str())
        .map_err(|e| redb_err("read history bytes", e))?
        .map(|guard| guard.value())
        .unwrap_or(0);
    if let Ok(added) = u64::try_from(delta) {
        return write_counter(&mut table, &key, current.saturating_add(added));
    }
    let removed = delta.unsigned_abs();
    write_counter(&mut table, &key, current.saturating_sub(removed))?;
    if removed <= current {
        return Ok(());
    }
    let mut overflow = removed - current;
    let legacy_key = tenant_key(database_id, tenant);
    let legacy = table
        .get(legacy_key.as_str())
        .map_err(|e| redb_err("read legacy history bytes", e))?
        .map(|guard| guard.value())
        .unwrap_or(0);
    if legacy > 0 {
        let taken = overflow.min(legacy);
        write_counter(&mut table, &legacy_key, legacy - taken)?;
        overflow -= taken;
    }
    if overflow > 0 {
        crate::diag::storage_bytes_underflow(
            HISTORY_COUNTER,
            database_id,
            tenant,
            Some(collection),
            current.saturating_add(legacy),
            removed,
        );
    }
    Ok(())
}

pub(in crate::engine::sparse) fn apply_reclaimable_delta(
    txn: &WriteTransaction,
    delta: StorageDelta,
) -> crate::Result<()> {
    for (database_id, tenant, collection, change) in delta.collection_changes() {
        adjust_collection_history_bytes(txn, database_id, tenant, collection, change)?;
    }
    Ok(())
}

/// Apply total stored-bytes and reclaimable history changes inside `txn`.
pub(in crate::engine::sparse) fn apply_versioned_delta(
    txn: &WriteTransaction,
    delta: VersionedDelta,
) -> crate::Result<()> {
    apply_reclaimable_delta(txn, delta.reclaimable)?;
    delta.total.apply(txn, SPARSE_COUNTER)
}

/// Insert `value` under `key` into a versioned table, updating total and reclaimable deltas.
pub(in crate::engine::sparse) fn insert_versioned_counted(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    key: &str,
    value: &[u8],
    delta: &mut VersionedDelta,
) -> crate::Result<()> {
    let (database_id, tenant, collection) = scope_of(key)?;
    let base = entity_base(key)?;
    let live_before = newest_live_bytes(table, base)?;
    let replaced = table
        .insert(key, value)
        .map_err(|e| redb_err("insert", e))?
        .map(|old| old.value().len());
    let total_change = match replaced {
        Some(old) => row_bytes(0, value.len()).saturating_sub(row_bytes(0, old)),
        None => row_bytes(key.len(), value.len()),
    };
    delta
        .total
        .add(database_id, tenant, collection, total_change);
    let live_after = newest_live_bytes(table, base)?;
    let reclaimable_change = total_change
        .saturating_sub(signed_len(live_after))
        .saturating_add(signed_len(live_before));
    delta
        .reclaimable
        .add(database_id, tenant, collection, reclaimable_change);
    Ok(())
}

/// Remove `key` from a versioned table, updating total and reclaimable deltas.
pub(in crate::engine::sparse) fn remove_versioned_counted(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    key: &str,
    delta: &mut VersionedDelta,
) -> crate::Result<()> {
    let (database_id, tenant, collection) = scope_of(key)?;
    let base = entity_base(key)?;
    let live_before = newest_live_bytes(table, base)?;
    let removed = table
        .remove(key)
        .map_err(|e| redb_err("remove", e))?
        .map(|old| old.value().len());
    if let Some(len) = removed {
        let total_change = row_bytes(key.len(), len).saturating_neg();
        delta
            .total
            .add(database_id, tenant, collection, total_change);
        let live_after = newest_live_bytes(table, base)?;
        let reclaimable_change = total_change
            .saturating_sub(signed_len(live_after))
            .saturating_add(signed_len(live_before));
        delta
            .reclaimable
            .add(database_id, tenant, collection, reclaimable_change);
    }
    Ok(())
}

/// Remove an entry known to belong strictly to reclaimable history (a superseded
/// version or a terminal tombstone purged by horizon cleanup).
pub(in crate::engine::sparse) fn remove_reclaimable_counted(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    key: &str,
    delta: &mut VersionedDelta,
) -> crate::Result<()> {
    let (database_id, tenant, collection) = scope_of(key)?;
    let removed = table
        .remove(key)
        .map_err(|e| redb_err("remove", e))?
        .map(|old| old.value().len());
    if let Some(len) = removed {
        let change = row_bytes(key.len(), len).saturating_neg();
        delta.total.add(database_id, tenant, collection, change);
        delta
            .reclaimable
            .add(database_id, tenant, collection, change);
    }
    Ok(())
}

/// Remove every entry within `[lo, hi)`, recording total and reclaimable deltas
/// in a single forward pass without extra per-entity seeks. Assumes all versions
/// of every entity in the deleted range lie within `[lo, hi)`.
pub(in crate::engine::sparse) fn remove_all_in_range_counted(
    table: &mut redb::Table<'_, &'static str, &'static [u8]>,
    lo: &str,
    hi: &str,
    delta: &mut VersionedDelta,
) -> crate::Result<usize> {
    let mut keys: Vec<String> = Vec::new();
    let mut prev: Option<(u64, u64, String, String, usize, bool)> = None;
    for r in table.range(lo..hi).map_err(|e| redb_err("range drop", e))? {
        let (k, v) = r.map_err(|e| redb_err("entry drop", e))?;
        let key_str = k.value();
        let (db, tid, coll) = scope_of(key_str)?;
        let base = entity_base(key_str)?;
        let entry_bytes = key_str.len().saturating_add(v.value().len());
        let is_live = v.value().first().copied() == Some(TAG_LIVE);
        delta
            .total
            .removed(db, tid, coll, key_str.len(), v.value().len());
        delta
            .reclaimable
            .removed(db, tid, coll, key_str.len(), v.value().len());
        if let Some((pdb, ptid, pcoll, pbase, pbytes, plive)) = prev.take() {
            if pbase == base && pdb == db && ptid == tid && pcoll == coll {
                // Superseded by current entry; stays in reclaimable.
            } else if plive {
                delta.reclaimable.add(pdb, ptid, &pcoll, signed_len(pbytes));
            }
        }
        prev = Some((
            db,
            tid,
            coll.to_owned(),
            base.to_owned(),
            entry_bytes,
            is_live,
        ));
        keys.push(key_str.to_string());
    }
    if let Some((pdb, ptid, pcoll, _, pbytes, plive)) = prev
        && plive
    {
        delta.reclaimable.add(pdb, ptid, &pcoll, signed_len(pbytes));
    }
    let count = keys.len();
    for k in &keys {
        table
            .remove(k.as_str())
            .map_err(|e| redb_err("remove drop", e))?;
    }
    Ok(count)
}

/// `(database_id, tenant, collection, reclaimable_bytes)` counter entry.
pub type HistoryBytesEntry = (u64, u64, Option<String>, u64);

impl SparseEngine {
    /// Bootstrap: ensure the history-bytes counter table exists, so a read
    /// transaction can open it before the first write.
    pub(in crate::engine::sparse) fn ensure_history_bytes_table(&self) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        {
            let _ = txn
                .open_table(DOCUMENT_HISTORY_BYTES)
                .map_err(|e| redb_err("open history bytes", e))?;
        }
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }

    /// Reclaimable versioned document and index bytes of `(database_id, tenant)`,
    /// summing all collection entries and any legacy `"{db}:{tenant}"` row.
    pub fn document_history_bytes(&self, database_id: u64, tenant: u64) -> crate::Result<u64> {
        let entries = self.document_history_entries_for_tenant(database_id, tenant)?;
        Ok(entries
            .into_iter()
            .fold(0u64, |acc, (_, b)| acc.saturating_add(b)))
    }

    /// Every `(collection, reclaimable_bytes)` entry for `(database_id, tenant)`.
    /// Legacy `"{db}:{tenant}"` rows return `collection: None`.
    pub fn document_history_entries_for_tenant(
        &self,
        database_id: u64,
        tenant: u64,
    ) -> crate::Result<Vec<(Option<String>, u64)>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = txn
            .open_table(DOCUMENT_HISTORY_BYTES)
            .map_err(|e| redb_err("open history bytes", e))?;
        let legacy_key = tenant_key(database_id, tenant);
        let prefix = format!("{database_id}:{tenant}:");
        let end = format!("{database_id}:{tenant};");
        let mut out = Vec::new();
        if let Some(guard) = table
            .get(legacy_key.as_str())
            .map_err(|e| redb_err("read legacy history bytes", e))?
            && guard.value() > 0
        {
            out.push((None, guard.value()));
        }
        for entry in table
            .range(prefix.as_str()..end.as_str())
            .map_err(|e| redb_err("range history bytes", e))?
        {
            let (k, v) = entry.map_err(|e| redb_err("read history bytes", e))?;
            let (_, _, coll) =
                parse_history_key(k.value()).ok_or_else(|| crate::Error::Storage {
                    engine: "sparse".into(),
                    detail: format!("invalid history bytes key: {:?}", k.value()),
                })?;
            if v.value() > 0 {
                out.push((coll.map(str::to_owned), v.value()));
            }
        }
        Ok(out)
    }

    /// Every `(database_id, tenant, collection, reclaimable_bytes)` counter entry.
    /// Legacy `"{db}:{tenant}"` rows return `collection: None`.
    pub fn document_history_entries(&self) -> crate::Result<Vec<HistoryBytesEntry>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = txn
            .open_table(DOCUMENT_HISTORY_BYTES)
            .map_err(|e| redb_err("open history bytes", e))?;
        let mut out = Vec::new();
        for entry in table
            .iter()
            .map_err(|e| redb_err("scan history bytes", e))?
        {
            let (k, v) = entry.map_err(|e| redb_err("read history bytes", e))?;
            let (db, tid, coll) =
                parse_history_key(k.value()).ok_or_else(|| crate::Error::Storage {
                    engine: "sparse".into(),
                    detail: format!("history bytes key names no tenant: {:?}", k.value()),
                })?;
            if v.value() > 0 {
                out.push((db, tid, coll.map(str::to_owned), v.value()));
            }
        }
        Ok(out)
    }

    /// Every unique `(database_id, tenant)` whose versioned history holds bytes.
    pub fn document_history_tenants(&self) -> crate::Result<Vec<(u64, u64)>> {
        let mut tenants: Vec<(u64, u64)> = self
            .document_history_entries()?
            .into_iter()
            .map(|(db, tid, _, _)| (db, tid))
            .collect();
        tenants.sort_unstable();
        tenants.dedup();
        Ok(tenants)
    }
}

#[cfg(test)]
#[path = "history_bytes_tests.rs"]
mod tests;
