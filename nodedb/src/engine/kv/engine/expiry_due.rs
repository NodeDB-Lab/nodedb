// SPDX-License-Identifier: BUSL-1.1

//! The expired keys a core holds for its data group's leader to reap.
//!
//! A core never reaps a key on its own. A local reap runs at each replica's
//! wall time, unordered against the writes of the log: one replica can reap
//! before a write of the key and another after it. Their version histories
//! and read-set verdicts then differ. Instead:
//!
//! 1. The maintenance tick moves every entry the wheel hands out into the
//!    due set ([`KvEngine::collect_due_expiries`]).
//! 2. The data group's leader reads its due set ([`KvEngine::due_expiries`])
//!    and proposes one `KvResolvedMutation::Reap` per key, through write
//!    admission like every other write.
//! 3. Every replica applies the reap at the same log position
//!    ([`KvEngine::reap_due`]): it reaps the key only while the key holds the
//!    named expiry, ends the version at that expiry's last ordinal, and drops
//!    the entry from its wheel and its due set.
//!
//! A stale due entry, one whose key a write gave another TTL, stays until
//! the leader proposes it. Its reap is a no-op that drops it everywhere.

use super::KvEngine;
use crate::engine::kv::ExpiredKey;
use crate::engine::kv::engine_helpers::{expiry_key, parse_expiry_key};

/// One expired key a core holds for a reap.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct DueExpiry {
    pub database_id: u64,
    pub tenant_id: u64,
    /// The collection as the table stores it.
    pub collection: String,
    pub key: Vec<u8>,
    /// The expiry instant the key held when the wheel handed it out.
    pub expire_at_ms: u64,
}

impl KvEngine {
    /// Advance the expiry wheel to `now_ms` and move every entry it hands
    /// out into the due set. Reaps nothing. Returns the entries moved.
    pub fn collect_due_expiries(&mut self, now_ms: u64) -> usize {
        let batch = self.expiry.tick(now_ms);
        let moved = batch.expired.len();
        self.due.extend(batch.expired);
        moved
    }

    /// At most `limit` due entries, in key order, none of `skip_databases`.
    /// The entries of a skipped database stay due, and take no share of `limit`.
    pub fn due_expiries(&self, limit: usize, skip_databases: &[u64]) -> Vec<DueExpiry> {
        self.due
            .iter()
            .filter_map(|(composite, expire_at_ms)| {
                let (database_id, tenant_id, collection, key) = parse_expiry_key(composite)?;
                if skip_databases.contains(&database_id) {
                    return None;
                }
                Some(DueExpiry {
                    database_id,
                    tenant_id,
                    collection,
                    key,
                    expire_at_ms: *expire_at_ms,
                })
            })
            .take(limit)
            .collect()
    }

    /// The number of due entries.
    pub fn due_len(&self) -> usize {
        self.due.len()
    }

    /// Apply a replicated reap of `key` at `expire_at_ms`: reap it while it
    /// holds exactly that expiry, ending the version at the expiry's last
    /// ordinal, and drop the entry from the wheel and the due set either
    /// way. `None` when the key holds another expiry or none.
    pub fn reap_due(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        expire_at_ms: u64,
    ) -> Option<ExpiredKey> {
        let composite = expiry_key(database_id, tenant_id, collection, key);
        // A replica whose wheel has not handed the entry out yet still
        // holds it there.
        self.expiry.cancel(&composite, expire_at_ms);
        self.due.remove(&(composite.clone(), expire_at_ms));
        self.reap_composite(&composite, expire_at_ms)
    }

    /// Hand out every due entry and reap each one, as a replicated reap of
    /// each does. Tests drive expiry with it.
    #[cfg(test)]
    pub fn tick_expiry(&mut self, now_ms: u64) -> Vec<ExpiredKey> {
        self.collect_due_expiries(now_ms);
        let due: Vec<DueExpiry> = self.due_expiries(usize::MAX, &[]);
        due.into_iter()
            .filter_map(|entry| {
                self.reap_due(
                    entry.database_id,
                    entry.tenant_id,
                    &entry.collection,
                    &entry.key,
                    entry.expire_at_ms,
                )
            })
            .collect()
    }
}

#[cfg(test)]
#[path = "expiry_due_tests.rs"]
mod tests;
