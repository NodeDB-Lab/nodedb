// SPDX-License-Identifier: BUSL-1.1

//! Sorted batch access to the surrogate PK map tables.
//!
//! A batch sorts its keys once. A read walks the forward table with one
//! cursor, and a write splices every new row in with one cursor. A cursor
//! seeks again only past a run of [`RESEEK_AFTER`] rows the batch does not
//! name. A batch of keys absent from the table costs one seek.

use std::cmp::Ordering;
use std::ops::Bound;

use redb::{ReadableTable, Table};

use super::surrogate_scope::SCOPE_PREFIX_LEN;
use super::types::catalog_err;

/// Rows a cursor steps past before it seeks to the next batch key instead.
const RESEEK_AFTER: usize = 16;

/// The distinct forward-table keys of one batch, in key order.
pub(super) struct SortedKeys {
    /// Every input key, scope prefix included, in input order.
    buf: Vec<u8>,
    /// Per distinct key, in key order: its byte range in `buf`.
    spans: Vec<(usize, usize)>,
    /// Per distinct key, in key order: the input index of its first occurrence.
    first: Vec<usize>,
    /// Per input index: the position of its key in `spans`.
    unique_of: Vec<usize>,
}

impl SortedKeys {
    /// Sort and deduplicate the forward-table keys of `pks` in `scope`.
    pub(super) fn new<'p>(scope: u64, pks: impl ExactSizeIterator<Item = &'p [u8]>) -> Self {
        let n = pks.len();
        let mut buf = Vec::new();
        let mut input_spans = Vec::with_capacity(n);
        let prefix = scope.to_be_bytes();
        for pk in pks {
            let start = buf.len();
            buf.extend_from_slice(&prefix);
            buf.extend_from_slice(pk);
            input_spans.push((start, buf.len()));
        }
        let key = |i: usize| &buf[input_spans[i].0..input_spans[i].1];
        let mut order: Vec<usize> = (0..n).collect();
        // Equal keys keep input order, so the first occurrence sorts first.
        order.sort_unstable_by(|&a, &b| key(a).cmp(key(b)).then(a.cmp(&b)));
        let mut spans: Vec<(usize, usize)> = Vec::with_capacity(n);
        let mut first: Vec<usize> = Vec::with_capacity(n);
        let mut unique_of = vec![0usize; n];
        for &i in &order {
            let is_repeat = first.last().is_some_and(|&f| key(f) == key(i));
            if !is_repeat {
                spans.push(input_spans[i]);
                first.push(i);
            }
            unique_of[i] = spans.len() - 1;
        }
        Self {
            buf,
            spans,
            first,
            unique_of,
        }
    }

    /// How many distinct keys the batch holds.
    pub(super) fn len(&self) -> usize {
        self.spans.len()
    }

    /// Distinct key `u`, scope prefix included.
    pub(super) fn key(&self, u: usize) -> &[u8] {
        let (start, end) = self.spans[u];
        &self.buf[start..end]
    }

    /// The pk bytes of distinct key `u`, without the scope prefix.
    pub(super) fn pk(&self, u: usize) -> &[u8] {
        &self.key(u)[SCOPE_PREFIX_LEN..]
    }

    /// The input index of the first occurrence of distinct key `u`.
    pub(super) fn first(&self, u: usize) -> usize {
        self.first[u]
    }

    /// The distinct key position of input index `i`.
    pub(super) fn unique_of(&self, i: usize) -> usize {
        self.unique_of[i]
    }
}

/// The value bound to each distinct key of `keys`, `None` for an absent key.
pub(super) fn probe(
    table: &impl ReadableTable<&'static [u8], u32>,
    keys: &SortedKeys,
) -> crate::Result<Vec<Option<u32>>> {
    let n = keys.len();
    let mut out = vec![None; n];
    let mut u = 0;
    while u < n {
        let mut cursor = table
            .lower_bound(Bound::Included(keys.key(u)))
            .map_err(|e| catalog_err("seek surrogate_pk", e))?;
        let mut skipped = 0;
        loop {
            let Some((k, v)) = cursor
                .next()
                .map_err(|e| catalog_err("step surrogate_pk", e))?
            else {
                return Ok(out);
            };
            let existing = k.value();
            // Batch keys below the next stored key are absent.
            while u < n && keys.key(u) < existing {
                u += 1;
                skipped = 0;
            }
            if u == n {
                return Ok(out);
            }
            if keys.key(u) == existing {
                out[u] = Some(v.value());
                u += 1;
                skipped = 0;
                if u == n {
                    return Ok(out);
                }
            } else {
                skipped += 1;
                if skipped >= RESEEK_AFTER {
                    break;
                }
            }
        }
    }
    Ok(out)
}

/// Bind each absent distinct key of `keys` to `value_of(u)` first-wins, and
/// return the value each key held before: `Some` for a key already bound,
/// `None` for a key this call inserted.
pub(super) fn merge_insert(
    table: &mut Table<'_, &'static [u8], u32>,
    keys: &SortedKeys,
    value_of: impl Fn(usize) -> u32,
) -> crate::Result<Vec<Option<u32>>> {
    let n = keys.len();
    let mut out = vec![None; n];
    let mut u = 0;
    while u < n {
        let mut cursor = table
            .lower_bound_mut(Bound::Included(keys.key(u)))
            .map_err(|e| catalog_err("seek surrogate_pk", e))?;
        let mut skipped = 0;
        while u < n {
            let next = cursor
                .peek_next()
                .map_err(|e| catalog_err("peek surrogate_pk", e))?
                .map(|(k, v)| (keys.key(u).cmp(k.value()), v.value()));
            match next {
                // The key sorts before the next stored row, or past the last
                // one: it is absent.
                None | Some((Ordering::Less, _)) => {
                    cursor
                        .insert_before(keys.key(u), value_of(u))
                        .map_err(|e| catalog_err("insert surrogate_pk", e))?;
                    u += 1;
                    skipped = 0;
                }
                Some((Ordering::Equal, bound)) => {
                    out[u] = Some(bound);
                    u += 1;
                    skipped = 0;
                    cursor
                        .next()
                        .map_err(|e| catalog_err("step surrogate_pk", e))?;
                }
                Some((Ordering::Greater, _)) => {
                    skipped += 1;
                    if skipped >= RESEEK_AFTER {
                        break;
                    }
                    cursor
                        .next()
                        .map_err(|e| catalog_err("step surrogate_pk", e))?;
                }
            }
        }
        cursor
            .close()
            .map_err(|e| catalog_err("close surrogate_pk cursor", e))?;
    }
    Ok(out)
}

/// Write each `(rev_key, pk_bytes)` row into the reverse table, overwriting
/// a row already stored under the key. A key repeated in `rows` keeps its
/// last pk.
pub(super) fn insert_rev_sorted(
    table: &mut Table<'_, u128, &'static [u8]>,
    mut rows: Vec<(u128, &[u8])>,
) -> crate::Result<()> {
    rows.sort_by_key(|&(key, _)| key);
    rows.dedup_by(|later, earlier| {
        let repeat = later.0 == earlier.0;
        if repeat {
            earlier.1 = later.1;
        }
        repeat
    });
    let mut overwrites: Vec<(u128, &[u8])> = Vec::new();
    let mut i = 0;
    while i < rows.len() {
        let mut cursor = table
            .lower_bound_mut(Bound::Included(rows[i].0))
            .map_err(|e| catalog_err("seek surrogate_pk_rev", e))?;
        let mut skipped = 0;
        while i < rows.len() {
            let (key, pk) = rows[i];
            let next = cursor
                .peek_next()
                .map_err(|e| catalog_err("peek surrogate_pk_rev", e))?
                .map(|(k, _)| key.cmp(&k.value()));
            match next {
                None | Some(Ordering::Less) => {
                    cursor
                        .insert_before(key, pk)
                        .map_err(|e| catalog_err("insert surrogate_pk_rev", e))?;
                    i += 1;
                    skipped = 0;
                }
                Some(Ordering::Equal) => {
                    overwrites.push((key, pk));
                    i += 1;
                    skipped = 0;
                    cursor
                        .next()
                        .map_err(|e| catalog_err("step surrogate_pk_rev", e))?;
                }
                Some(Ordering::Greater) => {
                    skipped += 1;
                    if skipped >= RESEEK_AFTER {
                        break;
                    }
                    cursor
                        .next()
                        .map_err(|e| catalog_err("step surrogate_pk_rev", e))?;
                }
            }
        }
        cursor
            .close()
            .map_err(|e| catalog_err("close surrogate_pk_rev cursor", e))?;
    }
    for (key, pk) in overwrites {
        table
            .insert(key, pk)
            .map_err(|e| catalog_err("overwrite surrogate_pk_rev", e))?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "surrogate_sorted_tests.rs"]
mod tests;
