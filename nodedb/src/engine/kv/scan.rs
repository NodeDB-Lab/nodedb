// SPDX-License-Identifier: BUSL-1.1

//! Cursor-based KV scan with optional glob pattern matching.

use nodedb_types::Surrogate;

use super::entry::KvEntry;
use super::hash_table::KvHashTable;

/// Result of a scan: `(entries, next_cursor_idx)`.
/// Entries are `(key_bytes, value_bytes)` references. `next_cursor_idx = 0` means scan complete.
pub type ScanBatch<'a> = (Vec<(&'a [u8], &'a [u8])>, usize);

/// Scan batch that also surfaces each row's stable surrogate.  Consumed
/// by the clone-delegated read path (snapshot-isolation ceiling filter).
pub type ScanBatchWithSurrogate<'a> = (Vec<(&'a [u8], &'a [u8], Surrogate)>, usize);

/// Parameters for a cursor-based [`super::engine::KvEngine::scan`].
///
/// Bundles all per-scan inputs so the method stays argument-count clean.
/// `surrogate_ceiling` enforces clone snapshot isolation: rows whose
/// surrogate exceeds the ceiling are hidden from the caller.
pub struct KvScanParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub cursor: &'a [u8],
    pub count: usize,
    pub now_ms: u64,
    pub match_pattern: Option<&'a str>,
    pub filter_field: Option<&'a str>,
    pub filter_value: Option<&'a [u8]>,
    /// `None` = no ceiling (full visibility). `Some(c)` = hide rows with surrogate > c.
    pub surrogate_ceiling: Option<u32>,
}

impl KvHashTable {
    /// Cursor-based scan: iterate entries starting from `cursor_idx`.
    ///
    /// Returns `(entries, next_cursor)`. `entries` contains up to `count`
    /// non-expired `(key, value)` pairs. `next_cursor` is `0` if the scan
    /// is complete, otherwise the next slot index to resume from.
    ///
    /// Scans the primary table first, then the rehash source (if active).
    /// Optionally filters keys by a glob-like prefix pattern.
    pub fn scan(
        &self,
        cursor_idx: usize,
        count: usize,
        now_ms: u64,
        match_pattern: Option<&str>,
    ) -> ScanBatch<'_> {
        let (rows, next) = self.scan_with_surrogate(cursor_idx, count, now_ms, match_pattern);
        (rows.into_iter().map(|(k, v, _)| (k, v)).collect(), next)
    }

    /// Like [`scan`], but surfaces each row's surrogate alongside its
    /// key/value so a caller can filter by clone snapshot-isolation
    /// ceiling (drop rows bound after the AS-OF point).
    pub fn scan_with_surrogate(
        &self,
        cursor_idx: usize,
        count: usize,
        now_ms: u64,
        match_pattern: Option<&str>,
    ) -> ScanBatchWithSurrogate<'_> {
        // Compute the real slot ceiling first so the capacity hint never
        // exceeds the number of rows that actually exist in the table.
        // `count` may be a large budget-derived ceiling (e.g. ~33 M for a
        // 512 MiB budget); blindly passing it to `with_capacity` would
        // eagerly allocate hundreds of MB even for a tiny collection.
        let total_slots = self.capacity() + self.rehash_source_len();
        let mut results = Vec::with_capacity(count.min(total_slots));

        let mut idx = cursor_idx;
        while results.len() < count && idx < total_slots {
            let entry = self.slot_at(idx);

            if let Some(e) = entry
                && !e.is_expired(now_ms)
                && matches_pattern(&e.key, match_pattern)
            {
                let value = self.read_value(e);
                results.push((e.key.as_slice(), value, e.surrogate));
            }
            idx += 1;
        }

        let next_cursor = if idx >= total_slots { 0 } else { idx };
        (results, next_cursor)
    }

    /// Visit the rows [`scan_with_surrogate`] reads, one at a time, with no
    /// result `Vec`.
    ///
    /// The walk covers the same slots in the same order, with the same expiry
    /// and pattern checks. `f(key, value, surrogate)` answers whether it keeps
    /// the row. The walk stops once `f` keeps `count` rows, so a row `f`
    /// refuses never counts toward `count`.
    ///
    /// Returns the next cursor index, `0` when the walk reached the last slot.
    /// An `Err` from `f` stops the walk and comes back unchanged.
    ///
    /// [`scan_with_surrogate`]: KvHashTable::scan_with_surrogate
    pub fn visit_with_surrogate<E, F>(
        &self,
        cursor_idx: usize,
        count: usize,
        now_ms: u64,
        match_pattern: Option<&str>,
        mut f: F,
    ) -> Result<usize, E>
    where
        F: FnMut(&[u8], &[u8], Surrogate) -> Result<bool, E>,
    {
        let total_slots = self.capacity() + self.rehash_source_len();

        let mut kept = 0usize;
        let mut idx = cursor_idx;
        while kept < count && idx < total_slots {
            let entry = self.slot_at(idx);

            if let Some(e) = entry
                && !e.is_expired(now_ms)
                && matches_pattern(&e.key, match_pattern)
            {
                let value = self.read_value(e);
                if f(e.key.as_slice(), value, e.surrogate)? {
                    kept += 1;
                }
            }
            idx += 1;
        }

        let next_cursor = if idx >= total_slots { 0 } else { idx };
        Ok(next_cursor)
    }

    /// Visit one page of a walk whose table can change between its pages.
    ///
    /// A key that stays in the table for the whole walk is visited at least
    /// once. A key written or removed between two pages can be visited or
    /// not. Slots move on a delete and on a rehash, so the walk steps over
    /// home buckets, the slot a key's hash names, and not over slots.
    ///
    /// The cursor counts through the buckets with its bits reversed. When the
    /// table doubles, a bucket splits into two that both come after the
    /// cursor, or both before it. During a rehash each step reads the bucket
    /// of the old table and the ones it splits into.
    ///
    /// A bucket is never cut, so a page can hold more than `count` rows. `0`
    /// starts the walk, and the returned `0` ends it. An `Err` from `f` stops
    /// the walk and comes back unchanged.
    pub fn visit_page<E, F>(
        &self,
        cursor: u64,
        count: usize,
        now_ms: u64,
        match_pattern: Option<&str>,
        mut f: F,
    ) -> Result<u64, E>
    where
        F: FnMut(&[u8], &[u8], Surrogate) -> Result<bool, E>,
    {
        let mut kept = 0usize;
        let mut cursor = cursor;
        loop {
            let mut offer = |entry: &KvEntry| -> Result<(), E> {
                if !entry.is_expired(now_ms)
                    && matches_pattern(&entry.key, match_pattern)
                    && f(&entry.key, self.read_value(entry), entry.surrogate)?
                {
                    kept += 1;
                }
                Ok(())
            };
            let primary = self.primary_slots();
            match self.rehash_slots() {
                None => {
                    visit_bucket(primary, cursor, &mut offer)?;
                    cursor = next_bucket(cursor, primary.len());
                }
                Some(source) => {
                    visit_bucket(source, cursor, &mut offer)?;
                    let split = (source.len() as u64 - 1) ^ (primary.len() as u64 - 1);
                    loop {
                        visit_bucket(primary, cursor, &mut offer)?;
                        cursor = next_bucket(cursor, primary.len());
                        if cursor & split == 0 {
                            break;
                        }
                    }
                }
            }
            if cursor == 0 || kept >= count {
                return Ok(cursor);
            }
        }
    }

    /// Access a slot by unified index (primary first, then rehash source).
    fn slot_at(&self, idx: usize) -> Option<&KvEntry> {
        let cap = self.capacity();
        if idx < cap {
            self.primary_slot(idx)
        } else {
            self.rehash_slot(idx - cap)
        }
    }
}

/// Pass each entry of the home bucket `cursor` names in `slots` to `f`.
///
/// The entries of one bucket sit side by side at or after its slot, since the
/// Robin Hood order keeps an entry nearer its home before one further away.
fn visit_bucket<E>(
    slots: &[Option<KvEntry>],
    cursor: u64,
    f: &mut impl FnMut(&KvEntry) -> Result<(), E>,
) -> Result<(), E> {
    let mask = slots.len() - 1;
    let home = cursor as usize & mask;
    for distance in 0..slots.len() {
        let Some(entry) = &slots[(home + distance) & mask] else {
            break;
        };
        let entry_home = entry.hash as usize & mask;
        if entry_home == home {
            f(entry)?;
        } else if (home + distance).wrapping_sub(entry_home) & mask < distance {
            break;
        }
    }
    Ok(())
}

/// The cursor after `cursor` over a table of `capacity` buckets: its bucket
/// bits, read in reverse, plus one. `0` after the last bucket.
fn next_bucket(cursor: u64, capacity: usize) -> u64 {
    let outside = !(capacity as u64 - 1);
    (cursor | outside)
        .reverse_bits()
        .wrapping_add(1)
        .reverse_bits()
}

/// Public entry point for pattern matching (used by engine.rs index scan path).
pub fn matches_pattern_pub(key: &[u8], pattern: Option<&str>) -> bool {
    matches_pattern(key, pattern)
}

/// Simple glob-style pattern matching for SCAN MATCH.
///
/// Supports `*` (match any sequence) and `?` (match single byte).
/// `None` pattern matches everything.
fn matches_pattern(key: &[u8], pattern: Option<&str>) -> bool {
    let Some(pattern) = pattern else {
        return true;
    };
    glob_match(pattern.as_bytes(), key)
}

/// Glob matching: `*` matches zero or more bytes, `?` matches exactly one byte.
pub(crate) fn glob_match(pattern: &[u8], input: &[u8]) -> bool {
    let mut pi = 0;
    let mut ii = 0;
    let mut star_pi = usize::MAX;
    let mut star_ii = 0;

    while ii < input.len() {
        if pi < pattern.len() && (pattern[pi] == b'?' || pattern[pi] == input[ii]) {
            pi += 1;
            ii += 1;
        } else if pi < pattern.len() && pattern[pi] == b'*' {
            star_pi = pi;
            star_ii = ii;
            pi += 1;
        } else if star_pi != usize::MAX {
            pi = star_pi + 1;
            star_ii += 1;
            ii = star_ii;
        } else {
            return false;
        }
    }

    while pi < pattern.len() && pattern[pi] == b'*' {
        pi += 1;
    }

    pi == pattern.len()
}

#[cfg(test)]
#[path = "scan_tests.rs"]
mod tests;
