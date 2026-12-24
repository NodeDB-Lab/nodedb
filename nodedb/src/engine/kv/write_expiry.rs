// SPDX-License-Identifier: BUSL-1.1

//! Single owner for the KV write expiry rule.
//!
//! Every direct put, batch put, atomic write, resolve handler, transaction
//! staging carry-over, and WAL replay arm resolves a write's resulting expiry
//! through [`KvWriteExpiry`] and [`KvEngine::resolve_write_expiry`].

use super::engine::KvEngine;
use super::entry::NO_EXPIRY;
use super::hash_table::EntryMeta;

/// How a KV write updates a key's expiry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KvWriteExpiry {
    /// Keep a live key's existing expiry (`expire_at_ms > now_ms`).
    /// An absent or already-expired key receives `NO_EXPIRY`.
    Preserve,
    /// Clear any existing expiry (`NO_EXPIRY`).
    Clear,
    /// Arm a relative TTL from `now_ms`. `0` acts as [`Self::Clear`].
    TtlMs(u64),
    /// Install an already-resolved absolute expiry instant verbatim
    /// (`NO_EXPIRY` / `0` = persistent).
    Absolute(u64),
}

impl KvWriteExpiry {
    /// Convert a `(ttl_ms, zero_ttl)` pair from a physical KV op into the
    /// engine's write-expiry rule.
    pub fn from_op_ttl(ttl_ms: u64, zero_ttl: nodedb_physical::physical_plan::KvZeroTtl) -> Self {
        if ttl_ms > 0 {
            Self::TtlMs(ttl_ms)
        } else {
            match zero_ttl {
                nodedb_physical::physical_plan::KvZeroTtl::Preserve => Self::Preserve,
                nodedb_physical::physical_plan::KvZeroTtl::Clear => Self::Clear,
            }
        }
    }
}

impl KvEngine {
    /// Resolve the absolute expiry instant a KV write installs at `now_ms`.
    ///
    /// Single owner of the KV write expiry rule: every live write, atomic op,
    /// resolver, staging helper, and WAL replay arm uses this.
    pub(crate) fn resolve_write_expiry(
        old_meta: Option<&EntryMeta>,
        now_ms: u64,
        rule: KvWriteExpiry,
    ) -> u64 {
        match rule {
            KvWriteExpiry::Preserve => old_meta
                .filter(|m| m.has_ttl && m.expire_at_ms > now_ms)
                .map_or(NO_EXPIRY, |m| m.expire_at_ms),
            KvWriteExpiry::Clear | KvWriteExpiry::TtlMs(0) => NO_EXPIRY,
            KvWriteExpiry::TtlMs(ttl_ms) => now_ms.saturating_add(ttl_ms),
            KvWriteExpiry::Absolute(instant) => instant,
        }
    }

    /// The live expiry instant of `key` at `now_ms`, or `NO_EXPIRY` (`0`) when
    /// the key is absent, persistent, or already expired at `now_ms`.
    pub fn live_expiry_at(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        now_ms: u64,
    ) -> u64 {
        let meta = self.get_ttl_meta(database_id, tenant_id, collection, key);
        Self::resolve_write_expiry(meta.as_ref(), now_ms, KvWriteExpiry::Preserve)
    }

    /// Resolve the absolute expiry instant that a write carrying `rule` will
    /// install on `key` at `now_ms`.
    pub fn resolve_key_write_expiry(
        &self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        key: &[u8],
        now_ms: u64,
        rule: KvWriteExpiry,
    ) -> u64 {
        let meta = match rule {
            KvWriteExpiry::Preserve => self.get_ttl_meta(database_id, tenant_id, collection, key),
            KvWriteExpiry::Clear | KvWriteExpiry::TtlMs(_) | KvWriteExpiry::Absolute(_) => None,
        };
        Self::resolve_write_expiry(meta.as_ref(), now_ms, rule)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::engine::kv::{KvPutParams, test_support::row_surrogate};

    #[test]
    fn resolve_write_expiry_enforces_preserve_clear_ttl_and_absolute() {
        let live = EntryMeta {
            has_ttl: true,
            expire_at_ms: 5_000,
        };
        let expired = EntryMeta {
            has_ttl: true,
            expire_at_ms: 1_000,
        };
        let persistent = EntryMeta {
            has_ttl: false,
            expire_at_ms: NO_EXPIRY,
        };

        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&live), 2_000, KvWriteExpiry::Preserve),
            5_000
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&expired), 2_000, KvWriteExpiry::Preserve),
            NO_EXPIRY
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&expired), 1_000, KvWriteExpiry::Preserve),
            NO_EXPIRY
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&persistent), 2_000, KvWriteExpiry::Preserve),
            NO_EXPIRY
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(None, 2_000, KvWriteExpiry::Preserve),
            NO_EXPIRY
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&live), 2_000, KvWriteExpiry::Clear),
            NO_EXPIRY
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&live), 2_000, KvWriteExpiry::TtlMs(0)),
            NO_EXPIRY
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&live), 2_000, KvWriteExpiry::TtlMs(900)),
            2_900
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&live), 2_000, KvWriteExpiry::Absolute(8_888)),
            8_888
        );
        assert_eq!(
            KvEngine::resolve_write_expiry(Some(&live), 2_000, KvWriteExpiry::Absolute(NO_EXPIRY)),
            NO_EXPIRY
        );
    }

    #[test]
    fn put_with_expiry_preserve_keeps_live_ttl_and_drops_expired_ttl() {
        let mut kv = KvEngine::new(0, 16, 0.75, 4, 64, 1000, 1024);
        let params = |value: &'static [u8], now_ms: u64| KvPutParams {
            database_id: 1,
            tenant_id: 1,
            collection: "c",
            key: b"k",
            value,
            ttl_ms: 0,
            now_ms,
            surrogate: row_surrogate(b"k"),
        };

        kv.put_with_expiry(params(b"v1", 1_000), KvWriteExpiry::TtlMs(5_000))
            .expect("seed with ttl");
        assert_eq!(kv.live_expiry_at(1, 1, "c", b"k", 2_000), 6_000);

        kv.put_with_expiry(params(b"v2", 2_000), KvWriteExpiry::Preserve)
            .expect("preserve live ttl");
        assert_eq!(kv.live_expiry_at(1, 1, "c", b"k", 2_000), 6_000);

        // Once expired at now_ms = 7_000, Preserve creates a fresh persistent row.
        kv.put_with_expiry(params(b"v3", 7_000), KvWriteExpiry::Preserve)
            .expect("overwrite expired row without reviving stale ttl");
        let meta = kv.get_ttl_meta(1, 1, "c", b"k").expect("meta");
        assert!(
            !meta.has_ttl,
            "expired ttl must not copy onto a fresh write"
        );
        assert_eq!(kv.get(1, 1, "c", b"k", 7_000), Some(b"v3".to_vec()));
    }
}
