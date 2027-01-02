// SPDX-License-Identifier: BUSL-1.1

//! Streaming bounded range scans (forward and reverse) and format-version
//! sentinel helpers over `INDEXES_VERSIONED`.

use std::ops::ControlFlow;

use nodedb_types::{StorageKey, Value};
use redb::{ReadableDatabase, ReadableTable};

use super::index::INDEXES_VERSIONED;
use super::index_visible::{BoundedEntryQuery, for_each_visible_entry_bounded, upper_value_bound};
use super::value_codec::{
    INDEX_FORMAT_VERSION_KEY, INDEX_FORMAT_VERSION_VALUE, encode_index_value, encode_text,
    f64_of_ordered,
};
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

/// One entry of an older index format, for the caller that finds the type of
/// its value.
#[derive(Debug, Clone, Copy)]
pub struct LegacyIndexEntry<'a> {
    pub database_id: u64,
    pub tenant: u64,
    pub coll: &'a str,
    pub field: &'a str,
    /// The text of the value, with no type.
    pub value: &'a str,
    pub doc_id: StorageKey,
}

/// Extract the `(start, end)` domain prefix pair (`("b:", "b;")`, etc.)
/// without fixed byte slicing so static index-slice gates stay clean.
#[inline]
fn domain_bounds(encoded: &str) -> Option<(&'static str, &'static str)> {
    if encoded.starts_with("b:") {
        Some(("b:", "b;"))
    } else if encoded.starts_with("n:") {
        Some(("n:", "n;"))
    } else if encoded.starts_with("s:") {
        Some(("s:", "s;"))
    } else {
        None
    }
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
        // Guard reversed or empty intervals before opening a read transaction.
        if let (Some((l, li)), Some((u, ui))) = (query.lower, query.upper)
            && (l > u || (l == u && !(li && ui)))
        {
            return Ok(());
        }
        let field_prefix = format!(
            "{}:{}:{}:{}:",
            query.database_id, query.tenant, query.coll, query.field
        );
        // Clamp single-sided scans to the bound's type domain (`b:`, `n:`, `s:`)
        // so e.g. `x < 10` never leaks booleans and `x > 10` never leaks strings.
        let lo = match (query.lower, query.upper) {
            (Some((lower, _)), _) => format!("{field_prefix}{lower}"),
            (None, Some((upper, _))) => match domain_bounds(upper) {
                Some((dom, _)) => format!("{field_prefix}{dom}"),
                None => field_prefix.clone(),
            },
            (None, None) => field_prefix.clone(),
        };
        let hi = match (query.lower, query.upper) {
            // No encoded value is a prefix of another, so every key of a value
            // up to `upper` sorts below `{upper};`.
            (_, Some((upper, true))) => format!("{field_prefix}{upper};"),
            (_, Some((upper, false))) => upper_value_bound(&field_prefix, upper),
            (Some((lower, _)), None) => match domain_bounds(lower) {
                Some((_, dom_end)) => format!("{field_prefix}{dom_end}"),
                None => format!(
                    "{}:{}:{}:{};",
                    query.database_id, query.tenant, query.coll, query.field
                ),
            },
            (None, None) => format!(
                "{}:{}:{}:{};",
                query.database_id, query.tenant, query.coll, query.field
            ),
        };
        if lo >= hi {
            return Ok(());
        }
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

    /// Check whether `INDEXES_VERSIONED` holds entries of an older format. An
    /// empty store is stamped with the current version and returns `Ok(false)`.
    pub fn index_format_needs_rebuild(&self) -> crate::Result<bool> {
        let txn = self.db.begin_read().map_err(|e| redb_err("read txn", e))?;
        let t = txn
            .open_table(INDEXES_VERSIONED)
            .map_err(|e| redb_err("open table", e))?;
        let target_ver = std::str::from_utf8(INDEX_FORMAT_VERSION_VALUE)
            .ok()
            .and_then(|s| s.parse::<u32>().ok())
            .unwrap_or(3);
        if let Some(v) = t
            .get(INDEX_FORMAT_VERSION_KEY)
            .map_err(|e| redb_err("get index format version", e))?
            && std::str::from_utf8(v.value())
                .ok()
                .and_then(|s| s.parse::<u32>().ok())
                .is_some_and(|cur| cur >= target_ver)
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

    /// Migrate the entries of an older format in place inside a single write
    /// transaction, preserving every entry's exact `(doc_id, sys_from)`
    /// and `TAG_LIVE` / `TAG_TOMBSTONE` byte so bitemporal `AS OF` history is
    /// never lost. `resolve` gives each entry its typed value.
    pub fn migrate_indexes_in_place<F>(&self, resolve: F) -> crate::Result<()>
    where
        F: Fn(LegacyIndexEntry<'_>) -> Value,
    {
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
            // Format 1 stored no version and no type. Format 2 tagged each
            // value, with a decimal as text.
            let tagged = t
                .get(INDEX_FORMAT_VERSION_KEY)
                .map_err(|e| redb_err("get index format version", e))?
                .is_some_and(|version| version.value() == b"2");
            let mut rewrites: Vec<(String, String, Vec<u8>)> = Vec::new();
            for entry in t.iter().map_err(|e| redb_err("iter indexes", e))? {
                let (k, v) = entry.map_err(|e| redb_err("iter entry", e))?;
                let key = k.value();
                if key == INDEX_FORMAT_VERSION_KEY {
                    continue;
                }
                if let Some(new_key) = rewrite_legacy_index_key(key, tagged, &resolve) {
                    rewrites.push((key.to_string(), new_key, v.value().to_vec()));
                }
            }
            for (old_key, new_key, val) in rewrites {
                t.remove(old_key.as_str())
                    .map_err(|e| redb_err("remove legacy index key", e))?;
                t.insert(new_key.as_str(), val.as_slice())
                    .map_err(|e| redb_err("insert index key", e))?;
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

/// Re-encode an older index key `"{db}:{tenant}:{coll}:{field}:{value}:{doc_id}\x00{sys_from:020}"`
/// into the current format using `resolve` while keeping the prefix, `doc_id`, and
/// `sys_from` verbatim.
///
/// `tagged` says that the value carries the type tag of format 2. An untagged
/// value that starts with `s:`, `n:` or `b:` is text a client wrote.
fn rewrite_legacy_index_key<F>(key: &str, tagged: bool, resolve: &F) -> Option<String>
where
    F: Fn(LegacyIndexEntry<'_>) -> Value,
{
    const DOC_ID_LEN: usize = 8;
    let mut parts = key.splitn(5, ':');
    let db: u64 = parts.next()?.parse().ok()?;
    let tenant: u64 = parts.next()?.parse().ok()?;
    let coll = parts.next()?;
    let field = parts.next()?;
    let rest = parts.next()?;
    let prefix_len = key.len() - rest.len();
    let (value_doc, sys_suffix) = rest.rsplit_once('\x00')?;
    let value_end = value_doc.len().checked_sub(DOC_ID_LEN + 1)?;
    if !value_doc.is_char_boundary(value_end) || value_doc.as_bytes()[value_end] != b':' {
        return None;
    }
    let value = &value_doc[..value_end];
    let doc_part = &value_doc[value_end + 1..];
    let doc_id = StorageKey::parse(doc_part)?;
    let text = if tagged {
        tagged_value_text(value)?
    } else {
        value.into()
    };
    let typed = resolve(LegacyIndexEntry {
        database_id: db,
        tenant,
        coll,
        field,
        value: &text,
        doc_id,
    });
    let encoded = encode_index_value(&typed).unwrap_or_else(|| encode_text(&text));
    Some(format!(
        "{}{encoded}:{doc_part}\x00{sys_suffix}",
        &key[..prefix_len]
    ))
}

/// The text of a value format 2 tagged: `b:0`, `s:{text}`, or
/// `n:{ieee_ordered_u64:016x}{distance:04x}`, where the distance of an integer
/// from its nearest `f64` is offset by `0x8000`. `None` for a value that is
/// none of these.
fn tagged_value_text(value: &str) -> Option<std::borrow::Cow<'_, str>> {
    match value.split_once(':')? {
        ("s", text) => Some(text.into()),
        ("b", "1") => Some("true".into()),
        ("b", "0") => Some("false".into()),
        ("n", number) => {
            let (ordered, distance) = number.split_at_checked(16)?;
            let nearest = f64_of_ordered(u64::from_str_radix(ordered, 16).ok()?);
            let distance = i128::from(u16::from_str_radix(distance, 16).ok()?) - 0x8000;
            Some(if distance == 0 {
                nearest.to_string().into()
            } else {
                (nearest as i128 + distance).to_string().into()
            })
        }
        _ => None,
    }
}

#[cfg(test)]
#[path = "index_bounded_tests.rs"]
mod tests;
