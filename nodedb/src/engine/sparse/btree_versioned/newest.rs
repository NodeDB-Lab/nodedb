// SPDX-License-Identifier: BUSL-1.1

//! The newest system-time ordinal the versioned document and index tables
//! hold.
//!
//! A committing transaction validates its reads against these values: a
//! collection, a row, or an index range is unchanged since a snapshot `S`
//! while its newest stored version, live or tombstone, sits at or below `S`.
//! Every value reads the stored keys only, so every replica that applied the
//! same versions answers alike.

use redb::{ReadableDatabase, ReadableTable};

use super::doc::DOCUMENTS_VERSIONED;
use super::index::INDEXES_VERSIONED;
use super::index_visible::upper_value_bound;
use super::key::{coll_prefix, coll_prefix_end, parse_sys_from};
use crate::engine::sparse::btree::{SparseEngine, redb_err};

/// The newest version one document collection holds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollectionNewest {
    pub database_id: u64,
    pub tenant: u64,
    pub collection: String,
    /// The newest `sys_from` of any version of any row.
    pub newest: i64,
}

/// The index entries [`SparseEngine::versioned_index_newest_in`] reads: every
/// entry of `field` in `coll` whose value lies in `[lower, upper]`. A `None`
/// bound is open.
#[derive(Debug, Clone, Copy)]
pub struct IndexNewestRange<'a> {
    pub database_id: u64,
    pub tenant: u64,
    pub coll: &'a str,
    pub field: &'a str,
    /// Inclusive lower value bound.
    pub lower: Option<&'a str>,
    /// Inclusive upper value bound.
    pub upper: Option<&'a str>,
}

/// The `"{db}:{tenant}:{coll}"` head and the `sys_from` of a versioned
/// document key `"{db}:{tenant}:{coll}:{doc_id}\x00{sys_from}"`.
fn split_doc_key(key: &str) -> Option<(&str, i64)> {
    let (head, _) = key.split_once('\x00')?;
    let (owner, _doc_id) = head.rsplit_once(':')?;
    Some((owner, parse_sys_from(key)?))
}

impl SparseEngine {
    /// The newest `sys_from` any stored version of `coll` holds, live,
    /// tombstone, or erased. `None` when the collection holds no version.
    ///
    /// Reads every version key of the collection. A key of another
    /// collection whose name extends `coll` past a `:` is skipped.
    pub fn versioned_collection_newest(
        &self,
        database_id: u64,
        tenant: u64,
        coll: &str,
    ) -> crate::Result<Option<i64>> {
        let lo = coll_prefix(database_id, tenant, coll);
        let hi = coll_prefix_end(database_id, tenant, coll);
        let owner = format!("{database_id}:{tenant}:{coll}");
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open documents_versioned", e))?;
        let mut newest: Option<i64> = None;
        for entry in table
            .range(lo.as_str()..hi.as_str())
            .map_err(|e| redb_err("range", e))?
        {
            let (key, _) = entry.map_err(|e| redb_err("entry", e))?;
            if let Some((key_owner, sys_from)) = split_doc_key(key.value())
                && key_owner == owner
            {
                newest = newest.max(Some(sys_from));
            }
        }
        Ok(newest)
    }

    /// The newest version of every document collection the table holds, in
    /// key order. Reads every version key once.
    pub fn versioned_newest_by_collection(&self) -> crate::Result<Vec<CollectionNewest>> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = txn
            .open_table(DOCUMENTS_VERSIONED)
            .map_err(|e| redb_err("open documents_versioned", e))?;
        let mut out: Vec<CollectionNewest> = Vec::new();
        for entry in table.iter().map_err(|e| redb_err("iter", e))? {
            let (key, _) = entry.map_err(|e| redb_err("entry", e))?;
            let Some((owner, sys_from)) = split_doc_key(key.value()) else {
                continue;
            };
            let mut parts = owner.splitn(3, ':');
            let (Some(db), Some(tenant), Some(collection)) =
                (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            let (Ok(database_id), Ok(tenant)) = (db.parse::<u64>(), tenant.parse::<u64>()) else {
                continue;
            };
            match out.last_mut() {
                Some(last)
                    if last.database_id == database_id
                        && last.tenant == tenant
                        && last.collection == collection =>
                {
                    last.newest = last.newest.max(sys_from);
                }
                _ => out.push(CollectionNewest {
                    database_id,
                    tenant,
                    collection: collection.to_string(),
                    newest: sys_from,
                }),
            }
        }
        Ok(out)
    }

    /// The newest `sys_from` of any index entry, live or tombstone, of
    /// `field` whose value lies in `[lower, upper]`. `None` when no entry
    /// does.
    ///
    /// A row that took a value of the range, left it, or was deleted while
    /// it held one wrote an entry of the range at its version, so the answer
    /// bounds every change an index read of the range observes.
    pub fn versioned_index_newest_in(&self, q: IndexNewestRange<'_>) -> crate::Result<Option<i64>> {
        let IndexNewestRange {
            database_id,
            tenant,
            coll,
            field,
            lower,
            upper,
        } = q;
        let field_prefix = format!("{database_id}:{tenant}:{coll}:{field}:");
        let lo = match lower {
            Some(lower) => format!("{field_prefix}{lower}"),
            None => field_prefix.clone(),
        };
        // Keys of `upper` itself end `"{upper}:{doc_id}"`, below
        // `"{upper};"`. Keys of a value below `upper` that sort past it in
        // key order stay below `upper_value_bound`.
        let hi = match upper {
            Some(upper) => {
                upper_value_bound(&field_prefix, upper).max(format!("{field_prefix}{upper};"))
            }
            None => format!("{database_id}:{tenant}:{coll}:{field};"),
        };
        if lo >= hi {
            return Ok(None);
        }
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let table = txn
            .open_table(INDEXES_VERSIONED)
            .map_err(|e| redb_err("open indexes_versioned", e))?;
        let mut newest: Option<i64> = None;
        for entry in table
            .range(lo.as_str()..hi.as_str())
            .map_err(|e| redb_err("range", e))?
        {
            let (key, _) = entry.map_err(|e| redb_err("entry", e))?;
            let key = key.value();
            let Some((head, _)) = key.split_once('\x00') else {
                continue;
            };
            let Some(rest) = head.strip_prefix(field_prefix.as_str()) else {
                continue;
            };
            let Some((value, _doc_id)) = rest.rsplit_once(':') else {
                continue;
            };
            let in_range = lower.is_none_or(|lower| value >= lower)
                && upper.is_none_or(|upper| value <= upper);
            if in_range && let Some(sys_from) = parse_sys_from(key) {
                newest = newest.max(Some(sys_from));
            }
        }
        Ok(newest)
    }
}

#[cfg(test)]
#[path = "newest_tests.rs"]
mod tests;
