// SPDX-License-Identifier: BUSL-1.1

//! Reversing one write of a key exactly, as a transaction rollback does.
//!
//! A write over a live version at `sys_from` either replaces it in place
//! (same ordinal) or ends it into history as `[sys_from, ordinal)`. A write
//! of an absent key inserts a live entry and ends nothing. So the state
//! before the write is the prior live entry at its own start, with the
//! ended version that starts at that start removed from history. The
//! reversal ends no version and draws no ordinal.

use nodedb_types::Surrogate;

use super::super::entry::{KvEntry, NO_EXPIRY};
use super::super::hash_helpers::{extract_value_from, free_value_from, hash_key, store_value_in};
use super::types::KvHashTable;

/// A live version a key held, at the ordinal that set it.
#[derive(Debug, Clone, Copy)]
pub struct LiveVersion<'a> {
    pub value: &'a [u8],
    /// Absolute expiry instant in ms, [`NO_EXPIRY`](super::super::entry::NO_EXPIRY)
    /// for none.
    pub expire_at_ms: u64,
    pub surrogate: Surrogate,
    pub sys_from: i64,
}

impl KvHashTable {
    /// Put `key` back to the state it held before one write. The live entry
    /// leaves without ending a version. With `prior`, the ended version
    /// starting at `prior.sys_from` leaves history, and `prior` is the live
    /// entry again. Returns the value the removed live entry held.
    pub fn restore_version(
        &mut self,
        key: &[u8],
        prior: Option<LiveVersion<'_>>,
    ) -> Option<Vec<u8>> {
        let removed = self.discard_live(key);
        if let Some(prior) = prior {
            self.history.remove_version(key, prior.sys_from);
            let value = store_value_in(&mut self.overflow, prior.value, self.inline_threshold);
            self.surrogate_to_key
                .insert(prior.surrogate.0, key.to_vec());
            let entry = KvEntry {
                hash: hash_key(key),
                key: key.to_vec(),
                value,
                expire_at_ms: prior.expire_at_ms,
                surrogate: prior.surrogate,
                sys_from: prior.sys_from,
            };
            self.entry_bytes += entry.mem_size();
            self.adjust_ttl_count(NO_EXPIRY, prior.expire_at_ms);
            Self::robin_hood_insert(&mut self.slots, entry);
            self.len += 1;
            self.maybe_start_rehash();
        }
        removed
    }

    /// Remove the live entry of `key` without ending a version. Returns the
    /// value it held.
    fn discard_live(&mut self, key: &[u8]) -> Option<Vec<u8>> {
        let h = hash_key(key);
        let slots = if Self::probe_find_index_static(&self.slots, h, key).is_some() {
            &mut self.slots
        } else {
            self.rehash_source.as_mut()?
        };
        let idx = Self::probe_find_index_static(slots, h, key)?;
        let entry = slots.get_mut(idx).and_then(Option::take)?;
        Self::repair_after_delete_static(slots, idx);
        let value = extract_value_from(&entry.value, &self.overflow);
        free_value_from(&entry.value, &mut self.overflow);
        self.surrogate_to_key.remove(&entry.surrogate.0);
        self.len -= 1;
        self.entry_bytes = self.entry_bytes.saturating_sub(entry.mem_size());
        self.adjust_ttl_count(entry.expire_at_ms, NO_EXPIRY);
        Some(value)
    }
}

#[cfg(test)]
#[path = "restore_tests.rs"]
mod tests;
