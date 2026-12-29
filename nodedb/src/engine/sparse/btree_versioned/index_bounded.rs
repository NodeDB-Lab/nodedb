// SPDX-License-Identifier: BUSL-1.1

//! Streaming bounded range scans (forward and reverse) and format-version
//! sentinel helpers over `INDEXES_VERSIONED`.

use std::ops::ControlFlow;

use nodedb_types::StorageKey;
use redb::{ReadableDatabase, ReadableTable};

use super::index::INDEXES_VERSIONED;
use super::index_visible::{BoundedEntryQuery, for_each_visible_entry_bounded, upper_value_bound};
use super::value_codec::{INDEX_FORMAT_VERSION_KEY, INDEX_FORMAT_VERSION_VALUE};
use crate::engine::sparse::btree::{SparseEngine, redb_err};

/// Arguments for [`SparseEngine::versioned_index_range_bounded`].
#[derive(Debug, Clone, Copy)]
pub struct VersionedIndexBounded<'a> {
    pub database_id: u64,
    pub tenant: u64,
    pub coll: &'a str,
    pub field: &'a str,
    /// `(value, inclusive)` lower bound. `None` = unbounded below.
    pub lower: Option<(&'a str, bool)>,
    /// `(value, inclusive)` upper bound. `None` = unbounded above.
    pub upper: Option<(&'a str, bool)>,
    /// `true` = ascending byte order; `false` = descending byte order.
    pub ascending: bool,
    /// System-time ordinal cut (`None` = current).
    pub sys_cutoff: Option<i64>,
}

impl SparseEngine {
    /// Stream `(doc_id)` entries for `field` matching `query`, in exact
    /// ascending or descending encoded-value order, stopping immediately when
    /// `visit` returns `ControlFlow::Break(())`.
    pub fn versioned_index_range_bounded<F>(
        &self,
        query: VersionedIndexBounded<'_>,
        visit: F,
    ) -> crate::Result<()>
    where
        F: FnMut(StorageKey) -> crate::Result<ControlFlow<()>>,
    {
        let field_prefix = format!(
            "{}:{}:{}:{}:",
            query.database_id, query.tenant, query.coll, query.field
        );
        let lo = match query.lower {
            Some((lower, _)) => format!("{field_prefix}{lower}"),
            None => field_prefix.clone(),
        };
        let hi = match query.upper {
            Some((upper, true)) => format!("{field_prefix}{upper}~"),
            Some((upper, false)) => upper_value_bound(&field_prefix, upper),
            None => format!(
                "{}:{}:{}:{};",
                query.database_id, query.tenant, query.coll, query.field
            ),
        };
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(INDEXES_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        for_each_visible_entry_bounded(
            &t,
            BoundedEntryQuery {
                coll: query.coll,
                prefix: &field_prefix,
                start: &lo,
                end: &hi,
                lower: query.lower,
                upper: query.upper,
                ascending: query.ascending,
                cutoff: query.sys_cutoff,
            },
            visit,
        )
    }

    /// Check whether `INDEXES_VERSIONED` holds pre-v2 entries that must be
    /// rebuilt into the order-preserving v2 encoding. Empty stores are stamped
    /// `v2` immediately and return `Ok(false)`.
    pub fn index_format_needs_rebuild(&self) -> crate::Result<bool> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(INDEXES_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        if let Some(v) = t
            .get(INDEX_FORMAT_VERSION_KEY)
            .map_err(|e| redb_err("get index format version", e))?
            && v.value() >= INDEX_FORMAT_VERSION_VALUE
        {
            return Ok(false);
        }
        let mut has_data = false;
        for entry in t.iter().map_err(|e| redb_err("iter indexes", e))? {
            let (k, _) = entry.map_err(|e| redb_err("iter entry", e))?;
            if k.value() != INDEX_FORMAT_VERSION_KEY {
                has_data = true;
                break;
            }
        }
        drop(t);
        drop(txn);
        if !has_data {
            self.mark_index_format_current()?;
            return Ok(false);
        }
        Ok(true)
    }

    /// Migrate any pre-v2 `INDEXES_VERSIONED` entries in place inside a single
    /// write transaction, preserving every entry's exact `(doc_id, sys_from)`
    /// and `TAG_LIVE` / `TAG_TOMBSTONE` byte so bitemporal `AS OF` history is
    /// never lost. Stamps `__meta:index_format_version = b"2"` atomically.
    pub fn migrate_indexes_in_place_to_v2(&self) -> crate::Result<()> {
        if !self.index_format_needs_rebuild()? {
            return Ok(());
        }
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        {
            let mut t = txn
                .open_table(INDEXES_VERSIONED)
                .map_err(|e| redb_err("open table", e))?;
            let mut rewrites: Vec<(String, String, Vec<u8>)> = Vec::new();
            for entry in t.iter().map_err(|e| redb_err("iter indexes", e))? {
                let (k, v) = entry.map_err(|e| redb_err("iter entry", e))?;
                let key = k.value();
                if key == INDEX_FORMAT_VERSION_KEY {
                    continue;
                }
                if let Some(new_key) = rewrite_legacy_index_key(key) {
                    rewrites.push((key.to_string(), new_key, v.value().to_vec()));
                }
            }
            for (old_key, new_key, val) in rewrites {
                t.remove(old_key.as_str())
                    .map_err(|e| redb_err("remove legacy index key", e))?;
                t.insert(new_key.as_str(), val.as_slice())
                    .map_err(|e| redb_err("insert v2 index key", e))?;
            }
            t.insert(INDEX_FORMAT_VERSION_KEY, INDEX_FORMAT_VERSION_VALUE)
                .map_err(|e| redb_err("insert index format version", e))?;
        }
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }

    /// Record the current index format version sentinel in `INDEXES_VERSIONED`.
    pub fn mark_index_format_current(&self) -> crate::Result<()> {
        let txn = self
            .db
            .begin_write()
            .map_err(|e| redb_err("write txn", e))?;
        {
            let mut t = txn
                .open_table(INDEXES_VERSIONED)
                .map_err(|e| redb_err("open table", e))?;
            t.insert(INDEX_FORMAT_VERSION_KEY, INDEX_FORMAT_VERSION_VALUE)
                .map_err(|e| redb_err("insert index format version", e))?;
        }
        txn.commit().map_err(|e| redb_err("commit", e))?;
        Ok(())
    }
}

/// Re-encode a pre-v2 index key `"{db}:{tenant}:{coll}:{field}:{value}:{doc_id}\x00{sys_from:020}"`
/// into v2 format while keeping the prefix, `doc_id`, and `sys_from` verbatim.
/// Returns `None` if the value already carries a v2 prefix (`b:`/`n:`/`s:`).
fn rewrite_legacy_index_key(key: &str) -> Option<String> {
    use super::value_codec::{encode_bool, encode_f64, encode_i64, encode_text};

    const DOC_ID_LEN: usize = 8;
    // Locate the first 4 colons: `db:tenant:coll:field:`
    let mut colon_count = 0usize;
    let mut prefix_end = None;
    for (idx, b) in key.bytes().enumerate() {
        if b == b':' {
            colon_count += 1;
            if colon_count == 4 {
                prefix_end = Some(idx + 1);
                break;
            }
        }
    }
    let prefix_end = prefix_end?;
    let rest = &key[prefix_end..];
    let (value_doc, sys_suffix) = rest.rsplit_once('\x00')?;
    let value_end = value_doc.len().checked_sub(DOC_ID_LEN + 1)?;
    if !value_doc.is_char_boundary(value_end) || value_doc.as_bytes()[value_end] != b':' {
        return None;
    }
    let value = &value_doc[..value_end];
    if value.starts_with("s:") || value.starts_with("n:") || value.starts_with("b:") {
        return None;
    }
    let encoded = match value {
        "true" => encode_bool(true),
        "false" => encode_bool(false),
        other => {
            if let Ok(i) = other.parse::<i64>() {
                encode_i64(i)
            } else if let Ok(f) = other.parse::<f64>()
                && f.is_finite()
            {
                encode_f64(f).unwrap_or_else(|| encode_text(other))
            } else {
                encode_text(other)
            }
        }
    };
    let doc_part = &value_doc[value_end + 1..];
    Some(format!(
        "{}{encoded}:{doc_part}\x00{sys_suffix}",
        &key[..prefix_end]
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::sparse::btree_versioned::value::{VersionedIndexEntry, VersionedPut};

    fn test_engine() -> (tempfile::TempDir, SparseEngine) {
        let dir = tempfile::tempdir().expect("tempdir");
        let engine = SparseEngine::open(&dir.path().join("sparse.redb")).expect("open sparse");
        (dir, engine)
    }

    #[test]
    fn bounded_forward_and_reverse_respect_bounds_tombstones_cutoff_and_break() {
        let (_dir, engine) = test_engine();
        let keys = [
            (
                StorageKey::for_surrogate(nodedb_types::Surrogate::new(1)),
                "n:00000000000000018000",
                1,
            ),
            (
                StorageKey::for_surrogate(nodedb_types::Surrogate::new(2)),
                "n:00000000000000028000",
                2,
            ),
            (
                StorageKey::for_surrogate(nodedb_types::Surrogate::new(3)),
                "n:00000000000000038000",
                3,
            ),
            (
                StorageKey::for_surrogate(nodedb_types::Surrogate::new(4)),
                "n:00000000000000048000",
                4,
            ),
        ];
        for (doc_id, value, sys_from) in keys {
            engine
                .versioned_put(VersionedPut {
                    database_id: 0,
                    tenant: 0,
                    coll: "items",
                    doc_id: &doc_id,
                    sys_from,
                    valid_from_ms: 0,
                    valid_until_ms: i64::MAX,
                    body: b"{}",
                })
                .expect("put doc");
            engine
                .versioned_index_put(VersionedIndexEntry {
                    database_id: 0,
                    tenant: 0,
                    coll: "items",
                    field: "x",
                    value,
                    doc_id: &doc_id,
                    sys_from,
                })
                .expect("put idx");
        }
        // Tombstone doc 3 at sys_from = 10.
        engine
            .versioned_index_tombstone(VersionedIndexEntry {
                database_id: 0,
                tenant: 0,
                coll: "items",
                field: "x",
                value: "n:00000000000000038000",
                doc_id: &StorageKey::for_surrogate(nodedb_types::Surrogate::new(3)),
                sys_from: 10,
            })
            .expect("tombstone doc 3");

        // Forward inclusive [1, 4] at current state skips tombstoned doc 3.
        let mut fwd = Vec::new();
        engine
            .versioned_index_range_bounded(
                VersionedIndexBounded {
                    database_id: 0,
                    tenant: 0,
                    coll: "items",
                    field: "x",
                    lower: Some(("n:00000000000000018000", true)),
                    upper: Some(("n:00000000000000048000", true)),
                    ascending: true,
                    sys_cutoff: None,
                },
                |k| {
                    fwd.push(k.surrogate().as_u32());
                    Ok(ControlFlow::Continue(()))
                },
            )
            .expect("fwd bounded");
        assert_eq!(fwd, vec![1, 2, 4]);

        // Reverse exclusive (1, 4) at sys_cutoff = 5 still sees doc 3 live.
        let mut rev = Vec::new();
        engine
            .versioned_index_range_bounded(
                VersionedIndexBounded {
                    database_id: 0,
                    tenant: 0,
                    coll: "items",
                    field: "x",
                    lower: Some(("n:00000000000000018000", false)),
                    upper: Some(("n:00000000000000048000", false)),
                    ascending: false,
                    sys_cutoff: Some(5),
                },
                |k| {
                    rev.push(k.surrogate().as_u32());
                    Ok(ControlFlow::Continue(()))
                },
            )
            .expect("rev bounded");
        assert_eq!(rev, vec![3, 2]);

        // Reverse with early Break(()) stops after 1 item.
        let mut early = Vec::new();
        engine
            .versioned_index_range_bounded(
                VersionedIndexBounded {
                    database_id: 0,
                    tenant: 0,
                    coll: "items",
                    field: "x",
                    lower: None,
                    upper: None,
                    ascending: false,
                    sys_cutoff: None,
                },
                |k| {
                    early.push(k.surrogate().as_u32());
                    Ok(ControlFlow::Break(()))
                },
            )
            .expect("rev early stop");
        assert_eq!(early, vec![4]);
    }
}
