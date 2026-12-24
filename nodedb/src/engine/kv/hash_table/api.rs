// SPDX-License-Identifier: BUSL-1.1

//! Public KvHashTable API: get, put, delete, reap, set_expire, persist.
//!
//! Every mutation carries the system-time ordinal of the write. A write that
//! ends a stored version moves it into the table's history (see
//! `versioning.rs`), so a read at an earlier ordinal still sees it.

use nodedb_types::Surrogate;

use super::super::entry::{KvEntry, NO_EXPIRY};
use super::super::hash_helpers::{free_value_from, hash_key, read_value_from, store_value_in};
use super::super::history::VersionStamp;
use super::types::{EntryMeta, KvHashTable};
use super::versioning::{SlotArray, Superseded};

impl KvHashTable {
    /// Get a value by key. Returns None if not found or expired.
    ///
    /// Checks the primary table first, then the rehash source (if active).
    /// Expired keys return None (lazy expiry fallback).
    pub fn get(&self, key: &[u8], now_ms: u64) -> Option<&[u8]> {
        self.get_with_surrogate(key, now_ms).map(|(v, _)| v)
    }

    /// Get the value AND the row's stable surrogate for a key.  Used by
    /// the clone-delegated read path to filter rows whose binding was
    /// allocated AFTER the clone's AS-OF point (snapshot isolation).
    /// Returns `None` if the key is missing or expired.
    pub fn get_with_surrogate(&self, key: &[u8], now_ms: u64) -> Option<(&[u8], Surrogate)> {
        let entry = self.find_entry(key)?;
        if entry.is_expired(now_ms) {
            return None;
        }
        Some((read_value_from(entry, &self.overflow), entry.surrogate))
    }

    /// The live entry stored under `key`, primary table first, then the
    /// rehash source. Expiry-blind.
    pub(crate) fn find_entry(&self, key: &[u8]) -> Option<&KvEntry> {
        let h = hash_key(key);
        if let Some(entry) = self.probe_find(&self.slots, h, key) {
            return Some(entry);
        }
        let old = self.rehash_source.as_ref()?;
        self.probe_find(old, h, key)
    }

    /// Get entry metadata without returning the value.
    ///
    /// Returns the TTL state and expiry timestamp for a key, used by
    /// the KV engine to cancel old expiry entries before updates.
    /// Does NOT check expiry — returns metadata even for expired keys,
    /// since the caller needs the original `expire_at_ms` for cancellation.
    pub fn get_entry_meta(&self, key: &[u8]) -> Option<EntryMeta> {
        self.find_entry(key).map(|entry| EntryMeta {
            has_ttl: entry.has_ttl(),
            expire_at_ms: entry.expire_at_ms,
        })
    }

    /// Replace an existing entry's value and expiry at `ordinal`, keeping its
    /// surrogate. Returns the old value. An absent key is not written and
    /// returns `None`.
    pub fn rewrite(
        &mut self,
        key: &[u8],
        value: &[u8],
        expire_at_ms: u64,
        ordinal: i64,
    ) -> Option<Vec<u8>> {
        let surrogate = self.find_entry(key)?.surrogate;
        self.put(key, value, expire_at_ms, surrogate, ordinal)
    }

    /// Read a key's value ignoring expiry.
    ///
    /// Unlike [`get`], returns the bytes of an entry whose TTL has elapsed but
    /// which the expiry wheel has not reaped yet. The reaper needs them to
    /// remove the row's secondary/sorted index entries, which are keyed on the
    /// field values held in the value itself — by the time the reaper runs the
    /// TTL has elapsed by definition, so a `get` would report the row as
    /// already gone and the index entries would be stranded.
    ///
    /// A live entry that a rehash has not migrated yet exists ONLY in the
    /// rehash source, so the probe covers both tables.
    ///
    /// [`get`]: KvHashTable::get
    pub fn get_ignoring_expiry(&self, key: &[u8]) -> Option<&[u8]> {
        self.find_entry(key)
            .map(|entry| read_value_from(entry, &self.overflow))
    }

    /// Insert or update a key-value pair at system-time `ordinal`. Returns
    /// the old value bytes if overwritten.
    ///
    /// `surrogate` is the row's bound global identity, never
    /// `Surrogate::ZERO`: `KvEngine` refuses an unbound write before it
    /// reaches the table.
    /// - On insert of a new row, it is recorded in the reverse map.
    /// - On update of an existing row, the entry keeps the surrogate it was
    ///   first bound under, and the replaced version moves into history
    ///   ([`VersionStamp`]).
    ///
    /// Triggers incremental rehash migration if a rehash is in progress.
    /// Triggers a new rehash if the load factor exceeds the threshold.
    pub fn put(
        &mut self,
        key: &[u8],
        value: &[u8],
        expire_at_ms: u64,
        surrogate: Surrogate,
        ordinal: i64,
    ) -> Option<Vec<u8>> {
        // Progress incremental rehash.
        self.rehash_step();

        let h = hash_key(key);

        // Check if key exists in primary — update in place (no key copy needed).
        if let Some(idx) = Self::probe_find_index_static(&self.slots, h, key) {
            let superseded = {
                let slot = self.slots[idx].as_ref()?;
                let superseded = Superseded::of(slot, &self.overflow);
                free_value_from(&slot.value, &mut self.overflow);
                superseded
            };
            let stamp = VersionStamp::of(ordinal, superseded.sys_from);
            let new_kv_value = store_value_in(&mut self.overflow, value, self.inline_threshold);
            let entry = self.slots[idx].as_mut()?;
            entry.value = new_kv_value;
            entry.expire_at_ms = expire_at_ms;
            if let VersionStamp::NewVersion(at) = stamp {
                entry.sys_from = at;
            }
            let new_size = entry.mem_size();
            self.entry_bytes = self.entry_bytes.saturating_sub(superseded.mem_size) + new_size;
            self.adjust_ttl_count(superseded.expire_at_ms, expire_at_ms);
            return Some(self.end_version(key, superseded, stamp));
        }

        // Check rehash source — if found, remove from old and insert into primary.
        if let Some(old_slots) = self.rehash_source.as_mut()
            && let Some(idx) = Self::probe_find_index_static(old_slots, h, key)
        {
            let old_entry = old_slots[idx].take()?;
            Self::repair_after_delete_static(old_slots, idx);
            let superseded = Superseded::of(&old_entry, &self.overflow);
            free_value_from(&old_entry.value, &mut self.overflow);
            let stamp = VersionStamp::of(ordinal, superseded.sys_from);
            let new_kv_value = store_value_in(&mut self.overflow, value, self.inline_threshold);
            // The migrated entry keeps its bound surrogate, and its reverse-map
            // row already names this key.
            let new_entry = KvEntry {
                hash: h,
                key: key.to_vec(), // Only copy key when migrating from rehash source.
                value: new_kv_value,
                expire_at_ms,
                surrogate: old_entry.surrogate,
                sys_from: match stamp {
                    VersionStamp::SameVersion => superseded.sys_from,
                    VersionStamp::NewVersion(at) => at,
                },
            };
            self.entry_bytes =
                self.entry_bytes.saturating_sub(superseded.mem_size) + new_entry.mem_size();
            self.adjust_ttl_count(superseded.expire_at_ms, expire_at_ms);
            Self::robin_hood_insert(&mut self.slots, new_entry);
            return Some(self.end_version(key, superseded, stamp));
        }

        // New key — insert into primary. Single key copy here (unavoidable — entry owns key).
        // A key a delete or a reap ended starts its new version no earlier
        // than that end, so its versions never overlap. The ended version is
        // visible below its end only, so the new one may start at it.
        let sys_from = match self.history.newest_end(key) {
            Some(end) if end > ordinal => end,
            _ => ordinal,
        };
        let kv_value = store_value_in(&mut self.overflow, value, self.inline_threshold);
        self.surrogate_to_key.insert(surrogate.0, key.to_vec());
        let entry = KvEntry {
            hash: h,
            key: key.to_vec(),
            value: kv_value,
            expire_at_ms,
            surrogate,
            sys_from,
        };
        self.entry_bytes += entry.mem_size();
        self.adjust_ttl_count(NO_EXPIRY, expire_at_ms);
        Self::robin_hood_insert(&mut self.slots, entry);
        self.len += 1;

        // Check if we need to start a rehash.
        self.maybe_start_rehash();

        None
    }

    /// Delete a key at system-time `ordinal`. Returns true if the key existed
    /// and was removed. The removed version moves into history, ended at the
    /// delete.
    pub fn delete(&mut self, key: &[u8], ordinal: i64) -> bool {
        let h = hash_key(key);
        if let Some(idx) = Self::probe_find_index_static(&self.slots, h, key) {
            return self.retire_slot(SlotArray::Primary, idx, ordinal);
        }
        if let Some(old_slots) = self.rehash_source.as_ref()
            && let Some(idx) = Self::probe_find_index_static(old_slots, h, key)
        {
            return self.retire_slot(SlotArray::RehashSource, idx, ordinal);
        }
        false
    }

    /// Remove an expired entry by key at system-time `ordinal` (called by
    /// the expiry wheel reaper). Only removes if the entry still exists and
    /// its expire_at_ms matches. The reaped version moves into history.
    pub fn reap_expired(&mut self, key: &[u8], expected_expire_ms: u64, ordinal: i64) -> bool {
        let h = hash_key(key);
        if let Some(idx) = Self::probe_find_index_static(&self.slots, h, key)
            && self.slots[idx]
                .as_ref()
                .is_some_and(|e| e.expire_at_ms == expected_expire_ms)
        {
            return self.retire_slot(SlotArray::Primary, idx, ordinal);
        }
        if let Some(old_slots) = self.rehash_source.as_ref()
            && let Some(idx) = Self::probe_find_index_static(old_slots, h, key)
            && old_slots[idx]
                .as_ref()
                .is_some_and(|e| e.expire_at_ms == expected_expire_ms)
        {
            return self.retire_slot(SlotArray::RehashSource, idx, ordinal);
        }
        false
    }

    /// Update the TTL of a live key at system-time `ordinal`. Returns `false`
    /// without mutating state when the key is absent or already expired at
    /// `now_ms`. The version with the old expiry moves into history.
    pub fn set_expire(&mut self, key: &[u8], expire_at_ms: u64, now_ms: u64, ordinal: i64) -> bool {
        self.set_expire_inner(key, expire_at_ms, Some(now_ms), ordinal)
    }

    /// Remove TTL from a live key (make it persistent) at system-time
    /// `ordinal`. Returns `false` without mutating state when absent or
    /// already expired at `now_ms`.
    pub fn persist(&mut self, key: &[u8], now_ms: u64, ordinal: i64) -> bool {
        self.set_expire(key, NO_EXPIRY, now_ms, ordinal)
    }

    /// Update the TTL of a stored key during WAL replay, ignoring replay-time
    /// wall clock so committed `PUT + EXPIRE` / `PUT + PERSIST` sequences
    /// recover even after the original TTL elapsed before restart.
    pub fn set_expire_for_replay(&mut self, key: &[u8], expire_at_ms: u64, ordinal: i64) -> bool {
        self.set_expire_inner(key, expire_at_ms, None, ordinal)
    }

    /// Remove TTL from a stored key during WAL replay (expiry-blind).
    pub fn persist_for_replay(&mut self, key: &[u8], ordinal: i64) -> bool {
        self.set_expire_for_replay(key, NO_EXPIRY, ordinal)
    }

    fn set_expire_inner(
        &mut self,
        key: &[u8],
        expire_at_ms: u64,
        live_at_ms: Option<u64>,
        ordinal: i64,
    ) -> bool {
        let h = hash_key(key);
        let (array, idx) = if let Some(idx) = Self::probe_find_index_static(&self.slots, h, key) {
            (SlotArray::Primary, idx)
        } else if let Some(old_slots) = self.rehash_source.as_ref()
            && let Some(idx) = Self::probe_find_index_static(old_slots, h, key)
        {
            (SlotArray::RehashSource, idx)
        } else {
            return false;
        };
        let Some(entry) = self.slot_ref(array, idx) else {
            return false;
        };
        if live_at_ms.is_some_and(|now_ms| entry.is_expired(now_ms)) {
            return false;
        }
        let superseded = Superseded::of(entry, &self.overflow);
        let stamp = VersionStamp::of(ordinal, superseded.sys_from);
        if let Some(entry) = self.slot_mut(array, idx) {
            entry.expire_at_ms = expire_at_ms;
            if let VersionStamp::NewVersion(at) = stamp {
                entry.sys_from = at;
            }
        }
        self.adjust_ttl_count(superseded.expire_at_ms, expire_at_ms);
        self.end_version(key, superseded, stamp);
        true
    }
}

#[cfg(test)]
#[path = "api_tests.rs"]
mod tests;
