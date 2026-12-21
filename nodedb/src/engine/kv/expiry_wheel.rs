// SPDX-License-Identifier: BUSL-1.1

//! Timing wheel for deterministic KV key expiry.
//!
//! O(1) insert. `cancel` scans one bucket and `tick` scans every bucket.
//! One wheel per TPC core — no cross-core coordination.
//!
//! Design:
//! - `SLOTS` buckets, chosen by a key's absolute expiry tick. The bucket of an
//!   entry never moves as time advances, so `cancel` always probes the bucket
//!   `insert` used.
//! - Per-tick reap budget: at most `reap_budget` expirations per `tick()` call,
//!   then yield back to the reactor. Prevents mass-expiry events from stalling
//!   the TPC core (the "reaper lockup" problem).
//! - Expired-but-not-yet-reaped keys are invisible to GET via lazy fallback
//!   in the hash table, so correctness is preserved even when reaping is
//!   spread across multiple ticks.

/// Number of buckets.
const SLOTS: usize = 256;

/// An expiry entry: the key + its absolute expiry timestamp.
#[derive(Debug, Clone)]
struct ExpiryEntry {
    key: Vec<u8>,
    expire_at_ms: u64,
}

/// A batch of keys to reap, returned by [`ExpiryWheel::tick`].
pub struct ReapBatch {
    /// Keys that should be deleted from the hash table.
    /// Each entry is `(key_bytes, expire_at_ms)`.
    pub expired: Vec<(Vec<u8>, u64)>,
    /// Number of entries still pending in this tick's slot (backlog).
    pub remaining: usize,
}

/// Timing wheel for KV key expiry.
///
/// `!Send` — owned by a single TPC core.
pub struct ExpiryWheel {
    /// `slots[i]` holds the keys whose expiry tick is `i` modulo `SLOTS`.
    slots: Vec<Vec<ExpiryEntry>>,

    /// Tick interval in milliseconds (default: 1000 = 1 second).
    tick_ms: u64,

    /// Maximum expirations per tick call.
    reap_budget: usize,

    /// Total number of entries across all slots.
    total_entries: usize,

    /// Entries that were deferred from a previous tick (budget exceeded).
    deferred: Vec<ExpiryEntry>,
}

impl ExpiryWheel {
    /// Create a new expiry wheel.
    ///
    /// - `tick_ms`: tick interval (default 1000ms).
    /// - `reap_budget`: max expirations per tick() call (default 1024).
    pub fn new(tick_ms: u64, reap_budget: usize) -> Self {
        Self {
            slots: (0..SLOTS).map(|_| Vec::new()).collect(),
            tick_ms: tick_ms.max(1),
            reap_budget,
            total_entries: 0,
            deferred: Vec::new(),
        }
    }

    /// Total number of tracked expiry entries.
    pub fn len(&self) -> usize {
        self.total_entries
    }

    pub fn is_empty(&self) -> bool {
        self.total_entries == 0
    }

    /// Number of entries deferred from previous ticks (backlog gauge).
    pub fn backlog(&self) -> usize {
        self.deferred.len()
    }

    /// Schedule a key for expiry at `expire_at_ms`.
    ///
    /// O(1) — computes the target slot and appends.
    pub fn insert(&mut self, key: Vec<u8>, expire_at_ms: u64) {
        let entry = ExpiryEntry { key, expire_at_ms };
        self.place_entry(entry);
        self.total_entries += 1;
    }

    /// Cancel a pending expiry for a key. O(n) scan of the target slot.
    ///
    /// Called when a key's TTL is removed (PERSIST) or updated (EXPIRE with new value).
    /// The slot is determined by the old `expire_at_ms`.
    pub fn cancel(&mut self, key: &[u8], expire_at_ms: u64) -> bool {
        // Check deferred first.
        if let Some(pos) = self
            .deferred
            .iter()
            .position(|e| e.key == key && e.expire_at_ms == expire_at_ms)
        {
            self.deferred.swap_remove(pos);
            self.total_entries -= 1;
            return true;
        }

        let slot = self.slot_of(expire_at_ms);
        remove_from_slot(
            &mut self.slots[slot],
            key,
            expire_at_ms,
            &mut self.total_entries,
        )
    }

    /// Drop every wheel entry whose composite key starts with
    /// `prefix`. Returns the number of entries removed.
    ///
    /// Called during collection hard-delete so the wheel does not
    /// carry stale entries for purged collections — without this,
    /// a large purged collection's TTL backlog would burn reap
    /// budget for no-op ticks until every entry's scheduled time
    /// had passed. Safe during a live wheel: entries are removed
    /// in-place; cursors are not advanced.
    pub fn purge_prefix(&mut self, prefix: &[u8]) -> usize {
        if prefix.is_empty() {
            return 0;
        }
        let matches = |e: &ExpiryEntry| e.key.starts_with(prefix);
        let mut removed = 0;
        let mut drop_from = |slot: &mut Vec<ExpiryEntry>| {
            let before = slot.len();
            slot.retain(|e| !matches(e));
            removed += before - slot.len();
        };
        for slot in &mut self.slots {
            drop_from(slot);
        }
        drop_from(&mut self.deferred);
        self.total_entries = self.total_entries.saturating_sub(removed);
        removed
    }

    /// Advance the wheel and return up to `reap_budget` expired keys.
    ///
    /// Call this from the TPC core's event loop at `tick_ms` intervals.
    /// For large time jumps, all wheel levels are swept for expired entries
    /// in a single pass, bounded by the reap budget.
    pub fn tick(&mut self, now_ms: u64) -> ReapBatch {
        let mut expired = Vec::new();

        // Drain deferred entries from previous ticks first.
        while !self.deferred.is_empty() && expired.len() < self.reap_budget {
            let Some(entry) = self.deferred.pop() else {
                break;
            };
            expired.push((entry.key, entry.expire_at_ms));
            self.total_entries -= 1;
        }

        if expired.len() >= self.reap_budget {
            return ReapBatch {
                remaining: self.deferred.len(),
                expired,
            };
        }

        // Sweep every bucket for entries expired by now_ms. Handles
        // arbitrary time jumps correctly.
        for slot in &mut self.slots {
            let entries = std::mem::take(slot);
            for entry in entries {
                if entry.expire_at_ms <= now_ms {
                    if expired.len() < self.reap_budget {
                        expired.push((entry.key, entry.expire_at_ms));
                        self.total_entries -= 1;
                    } else {
                        self.deferred.push(entry);
                    }
                } else {
                    slot.push(entry);
                }
            }
        }

        let remaining = self.deferred.len();
        ReapBatch { expired, remaining }
    }

    // -----------------------------------------------------------------------
    // Internal
    // -----------------------------------------------------------------------

    fn slot_of(&self, expire_at_ms: u64) -> usize {
        (expire_at_ms / self.tick_ms % SLOTS as u64) as usize
    }

    fn place_entry(&mut self, entry: ExpiryEntry) {
        let slot = self.slot_of(entry.expire_at_ms);
        self.slots[slot].push(entry);
    }
}

/// Remove a specific entry from a slot. Returns true if found and removed.
fn remove_from_slot(
    slot: &mut Vec<ExpiryEntry>,
    key: &[u8],
    expire_at_ms: u64,
    total_entries: &mut usize,
) -> bool {
    if let Some(pos) = slot
        .iter()
        .position(|e| e.key == key && e.expire_at_ms == expire_at_ms)
    {
        slot.swap_remove(pos);
        *total_entries -= 1;
        true
    } else {
        false
    }
}

#[cfg(test)]
#[path = "expiry_wheel_tests.rs"]
mod tests;
