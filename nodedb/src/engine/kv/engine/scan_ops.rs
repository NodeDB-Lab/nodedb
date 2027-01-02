// SPDX-License-Identifier: BUSL-1.1

//! `KvEngine::scan_visit` and the `scan` / `scan_for_each` forms built on it:
//! cursor-based iteration with optional key pattern matching and
//! index-accelerated predicate pushdown.

use std::convert::Infallible;

use nodedb_types::Surrogate;

use super::{KvEngine, ScanResult};
use crate::engine::kv::engine_helpers::table_key;
use crate::engine::kv::scan::{KvScanParams, matches_pattern_pub};

/// The candidate position an index-scan cursor names. An index-scan cursor
/// is the 8-byte big-endian position of the next candidate; any other
/// cursor starts at the first candidate.
fn index_cursor_position(cursor: &[u8]) -> usize {
    <[u8; 8]>::try_from(cursor)
        .map(u64::from_be_bytes)
        .map_or(0, |pos| usize::try_from(pos).unwrap_or(usize::MAX))
}

/// The number a table cursor holds, as 8 or 4 big-endian bytes. Any other
/// length starts the walk.
fn cursor_number(cursor: &[u8]) -> u64 {
    if let Some(bytes) = cursor.first_chunk::<8>() {
        u64::from_be_bytes(*bytes)
    } else if let Some(bytes) = cursor.first_chunk::<4>() {
        u64::from(u32::from_be_bytes(*bytes))
    } else {
        0
    }
}

impl KvEngine {
    /// SCAN: cursor-based iteration with optional key pattern matching and
    /// index-accelerated predicate pushdown.
    ///
    /// Returns `(entries, next_cursor_bytes)` with up to `count` visible
    /// `(key, value)` rows. `next_cursor_bytes` is empty when the scan is
    /// complete. The rows are the ones [`Self::scan_visit`] visits.
    pub fn scan(&self, params: KvScanParams<'_>) -> ScanResult {
        let mut rows = Vec::new();
        let next = self.scan_visit(params, |key, value, _| -> Result<bool, Infallible> {
            rows.push((key.to_vec(), value.to_vec()));
            Ok(true)
        });
        match next {
            Ok(next_cursor) => (rows, next_cursor),
            Err(never) => match never {},
        }
    }

    /// Pass each row [`Self::scan_visit`] visits to `f`, up to `params.count`
    /// rows. Every row counts.
    ///
    /// The callback receives borrowed slices. It copies any bytes it keeps
    /// past the call. An `Err` from `f` stops the walk and comes back
    /// unchanged.
    pub fn scan_for_each<F>(&self, params: KvScanParams<'_>, mut f: F) -> crate::Result<()>
    where
        F: FnMut(&[u8], &[u8]) -> crate::Result<()>,
    {
        self.scan_visit(params, |key, value, _| f(key, value).map(|()| true))
            .map(|_next_cursor| ())
    }

    /// Visit the visible rows of a scan one at a time, and stop once `f`
    /// keeps `params.count` of them.
    ///
    /// `f(key, value, surrogate)` answers whether it keeps the row. A row it refuses
    /// does not count toward `params.count`, so a caller that filters inside
    /// `f` stops after `count` matching rows. A row above
    /// `params.surrogate_ceiling` is never passed to `f`.
    ///
    /// A complete secondary index on `filter_field` answers the equality on
    /// `filter_value`: the walk reads only its candidates, none on a miss.
    /// Without such an index the walk reads the hash-table slots.
    ///
    /// Returns the cursor of the next page, empty when the walk is done. An
    /// `Err` from `f` stops the walk and comes back unchanged.
    pub fn scan_visit<E, F>(&self, params: KvScanParams<'_>, mut f: F) -> Result<Vec<u8>, E>
    where
        F: FnMut(&[u8], &[u8], Surrogate) -> Result<bool, E>,
    {
        let KvScanParams {
            database_id,
            tenant_id,
            collection,
            cursor,
            count,
            now_ms,
            match_pattern,
            filter_field,
            filter_value,
            surrogate_ceiling,
        } = params;
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return Ok(Vec::new());
        }
        let Some(table) = self.tables.get(&tkey) else {
            return Ok(Vec::new());
        };

        // Every stored entry holds a bound surrogate, so the ceiling alone
        // decides visibility.
        let surrogate_visible = |s: u32| surrogate_ceiling.is_none_or(|c| s <= c);

        if let Some(field) = filter_field
            && let Some(value) = filter_value
            && let Some(candidate_keys) = self
                .indexes
                .get(&tkey)
                .and_then(|idx_set| idx_set.complete_eq_candidates(field, value))
        {
            // The cursor of an index scan is the position of the next
            // candidate, so a caller paging with `count` reads every
            // candidate exactly once.
            let start = index_cursor_position(cursor).min(candidate_keys.len());
            let mut kept = 0usize;
            let mut next = candidate_keys.len();
            for (pos, pk) in candidate_keys.iter().copied().enumerate().skip(start) {
                if kept >= count {
                    next = pos;
                    break;
                }
                if let Some((val, surrogate)) = table.get_with_surrogate(pk, now_ms)
                    && (match_pattern.is_none() || matches_pattern_pub(pk, match_pattern))
                    && surrogate_visible(surrogate.as_u32())
                    && f(pk, val, surrogate)?
                {
                    kept += 1;
                }
            }
            return Ok(if next < candidate_keys.len() {
                (next as u64).to_be_bytes().to_vec()
            } else {
                Vec::new()
            });
        }

        let cursor_idx = cursor_number(cursor) as usize;
        let next_cursor_idx =
            table.visit_with_surrogate(cursor_idx, count, now_ms, match_pattern, |k, v, s| {
                if surrogate_visible(s.as_u32()) {
                    f(k, v, s)
                } else {
                    Ok(false)
                }
            })?;
        Ok(if next_cursor_idx == 0 {
            Vec::new()
        } else {
            (next_cursor_idx as u32).to_be_bytes().to_vec()
        })
    }

    /// Visit one page of a client's cursor walk. Writes can run between its
    /// pages, and a key that stays for the whole walk is still visited.
    ///
    /// Takes the inputs of [`Self::scan_visit`] and reads the table alone: the
    /// position of an index candidate moves when a write adds or removes one.
    /// `f` checks every filter. A page can keep more than `params.count` rows.
    ///
    /// Returns the cursor of the next page, empty when the walk is done. An
    /// `Err` from `f` stops the walk and comes back unchanged.
    pub fn scan_page_visit<E, F>(&self, params: KvScanParams<'_>, mut f: F) -> Result<Vec<u8>, E>
    where
        F: FnMut(&[u8], &[u8], Surrogate) -> Result<bool, E>,
    {
        let tkey = table_key(params.database_id, params.tenant_id, params.collection);
        if !self.table_identity_matches(
            tkey,
            params.database_id,
            params.tenant_id,
            params.collection,
        ) {
            return Ok(Vec::new());
        }
        let Some(table) = self.tables.get(&tkey) else {
            return Ok(Vec::new());
        };
        let next = table.visit_page(
            cursor_number(params.cursor),
            params.count,
            params.now_ms,
            params.match_pattern,
            |key, value, surrogate| {
                let visible = params
                    .surrogate_ceiling
                    .is_none_or(|ceiling| surrogate.as_u32() <= ceiling);
                Ok(visible && f(key, value, surrogate)?)
            },
        )?;
        Ok(if next == 0 {
            Vec::new()
        } else {
            next.to_be_bytes().to_vec()
        })
    }
}

#[cfg(test)]
#[path = "scan_ops_tests.rs"]
mod tests;
