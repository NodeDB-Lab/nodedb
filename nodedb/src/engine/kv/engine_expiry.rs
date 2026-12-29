// SPDX-License-Identifier: BUSL-1.1

//! KvEngine TTL operations: EXPIRE and PERSIST.

use super::engine::KvEngine;
use super::engine_helpers::{expiry_key, table_key};
use super::entry::NO_EXPIRY;

impl KvEngine {
    /// EXPIRE: set or update TTL on an existing key.
    /// Returns true if the key was found and TTL was set.
    pub fn expire(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        ttl_ms: u64,
        now_ms: u64,
    ) -> bool {
        self.mutate_expiry(
            KvExpiryKey {
                database_id,
                tenant_id,
                collection,
                key,
            },
            now_ms.saturating_add(ttl_ms),
            Some(now_ms),
        )
    }

    /// EXPIRE installing an already-resolved absolute expiry instant for WAL
    /// redo replay.
    ///
    /// `expire_at_ms` is the absolute wall-clock instant (ms since epoch) the
    /// key expires at. Unlike [`expire`], which checks liveness at `now_ms`,
    /// WAL redo replay stays expiry-blind so a committed `PUT + EXPIRE` pair
    /// recovers even when recovery runs after the original TTL elapsed.
    ///
    /// [`expire`]: KvEngine::expire
    pub fn expire_with_absolute_expiry(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        expire_at_ms: u64,
    ) -> bool {
        self.mutate_expiry(
            KvExpiryKey {
                database_id,
                tenant_id,
                collection,
                key,
            },
            expire_at_ms,
            None,
        )
    }

    /// PERSIST: remove TTL from a live key. Returns `false` without mutating
    /// state or cancelling the timer wheel when absent or already expired at
    /// `now_ms`.
    pub fn persist(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        now_ms: u64,
    ) -> bool {
        self.mutate_expiry(
            KvExpiryKey {
                database_id,
                tenant_id,
                collection,
                key,
            },
            NO_EXPIRY,
            Some(now_ms),
        )
    }

    /// PERSIST for WAL redo replay (expiry-blind so committed `PUT + PERSIST`
    /// recovers even after the original TTL elapsed before restart).
    pub fn persist_for_replay(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
    ) -> bool {
        self.mutate_expiry(
            KvExpiryKey {
                database_id,
                tenant_id,
                collection,
                key,
            },
            NO_EXPIRY,
            None,
        )
    }

    /// Single owner for live and replay TTL mutations. Checks liveness BEFORE
    /// drawing an ordinal, bumping the write epoch, or cancelling the timer
    /// wheel so a rejected expired-but-unreaped key stays scheduled for
    /// replicated `reap_due`.
    fn mutate_expiry(
        &mut self,
        target: KvExpiryKey<'_>,
        expire_at: u64,
        live_at_ms: Option<u64>,
    ) -> bool {
        let KvExpiryKey {
            database_id,
            tenant_id,
            collection,
            key,
        } = target;
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return false;
        }
        let Some(meta) = self.tables.get(&tkey).and_then(|t| t.get_entry_meta(key)) else {
            return false;
        };
        if live_at_ms.is_some_and(|now_ms| meta.has_ttl && now_ms >= meta.expire_at_ms) {
            return false;
        }
        if expire_at == NO_EXPIRY && live_at_ms.is_some() && !meta.has_ttl {
            return false;
        }

        let ordinal = self.write_ordinal();
        self.bump_write_epoch(tkey);
        let Some(table) = self.tables.get_mut(&tkey) else {
            return false;
        };

        if meta.has_ttl {
            let composite = expiry_key(database_id, tenant_id, collection, key);
            self.expiry.cancel(&composite, meta.expire_at_ms);
        }

        let found = match live_at_ms {
            Some(now_ms) => table.set_expire(key, expire_at, now_ms, ordinal),
            None => table.set_expire_for_replay(key, expire_at, ordinal),
        };
        if found && expire_at != NO_EXPIRY {
            let composite = expiry_key(database_id, tenant_id, collection, key);
            self.expiry.insert(composite, expire_at);
        }
        self.recharge_table(tkey);
        found
    }
}

/// Key address passed to [`KvEngine::mutate_expiry`].
#[derive(Clone, Copy)]
struct KvExpiryKey<'a> {
    database_id: u64,
    tenant_id: u64,
    collection: &'a str,
    key: &'a [u8],
}
