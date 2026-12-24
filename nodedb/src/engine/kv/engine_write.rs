// SPDX-License-Identifier: BUSL-1.1

//! KvEngine write operations: PUT, DELETE, EXPIRE, PERSIST.

use nodedb_types::Surrogate;

use super::engine::KvEngine;
use super::engine_helpers::{
    decode_document, expiry_key, extract_all_field_values_from_msgpack, table_key,
};
use super::entry::NO_EXPIRY;
use super::write_expiry::KvWriteExpiry;
use super::write_refusal::{KvRowTooLarge, KvWriteRefusal};

/// Parameters for [`KvEngine::put`].
#[derive(Debug, Clone, Copy)]
pub struct KvPutParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub now_ms: u64,
    /// The row's bound identity, never `Surrogate::ZERO`. An existing row
    /// keeps the surrogate it was first bound under.
    pub surrogate: Surrogate,
}

/// Parameters for [`KvEngine::rewrite_with_absolute_expiry`]: a new value
/// for a row the table already holds. It carries no surrogate: the row keeps
/// the identity it was bound under.
#[derive(Debug, Clone, Copy)]
pub struct KvRewriteParams<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub ttl_ms: u64,
    pub now_ms: u64,
}

/// A KV write refused because it binds a row to `Surrogate::ZERO`. Every
/// stored row is bound, so the engine writes nothing for it.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "KV write into '{collection}' binds a row to Surrogate::ZERO; every row must be bound \
     before it is stored"
)]
pub struct UnboundKvWrite {
    pub collection: String,
}

impl UnboundKvWrite {
    /// The refusal of a write binding `surrogate` into `collection`, or `Ok`
    /// when it is bound. A multi-row write checks every row with this before
    /// it writes any.
    pub fn check(collection: &str, surrogate: Surrogate) -> Result<(), Self> {
        if surrogate == Surrogate::ZERO {
            return Err(Self {
                collection: collection.to_owned(),
            });
        }
        Ok(())
    }
}

/// See [`UnboundKvWrite::check`].
pub(super) fn require_bound(collection: &str, surrogate: Surrogate) -> Result<(), UnboundKvWrite> {
    UnboundKvWrite::check(collection, surrogate)
}

/// The identity a resolved write leaves on its row.
#[derive(Clone, Copy)]
enum RowIdentity {
    /// Bind the row to this surrogate. An existing row keeps its own.
    Bind(Surrogate),
    /// Keep the existing row's surrogate. An absent row is not written.
    KeepExisting,
}

impl KvEngine {
    /// PUT: insert or update. Returns old value if overwritten.
    ///
    /// If `ttl_ms > 0`, schedules expiry. If the key already had a TTL,
    /// the old expiry is cancelled and replaced.
    ///
    /// `surrogate` is the row's stable global identity. An existing entry
    /// keeps the surrogate it was first bound under. A rewrite of an existing
    /// row that allocates no identity uses
    /// [`KvEngine::rewrite_with_absolute_expiry`]. A `Surrogate::ZERO` write,
    /// or a key and value over the row limit, is refused with
    /// [`KvWriteRefusal`] and writes nothing.
    pub fn put(&mut self, params: KvPutParams<'_>) -> Result<Option<Vec<u8>>, KvWriteRefusal> {
        let rule = KvWriteExpiry::TtlMs(params.ttl_ms);
        self.put_with_expiry(params, rule)
    }

    /// PUT governed by [`KvWriteExpiry`].
    ///
    /// Single engine write entry point for live writes that preserve a live
    /// row's expiry, clear it, arm a relative TTL, or install an absolute
    /// expiry instant. `params.ttl_ms` is unused here: `rule` determines the
    /// resulting expiry.
    pub fn put_with_expiry(
        &mut self,
        params: KvPutParams<'_>,
        rule: KvWriteExpiry,
    ) -> Result<Option<Vec<u8>>, KvWriteRefusal> {
        self.put_resolved(params, rule)
    }

    /// PUT installing an already-resolved absolute expiry instant.
    ///
    /// `expire_at_ms` is the absolute wall-clock instant (ms since epoch) the
    /// key expires at, or [`NO_EXPIRY`] (`0`) for no TTL. Unlike [`put`], which
    /// derives expiry as `now_ms + ttl_ms`, this installs the supplied instant
    /// verbatim. WAL redo replay uses it so a TTL'd key recovers with the exact
    /// expiry the original write computed — recomputing `now_ms + ttl_ms` at
    /// recovery time would push expiry forward by the crash-to-restart delay.
    ///
    /// [`put`]: KvEngine::put
    pub fn put_with_absolute_expiry(
        &mut self,
        params: KvPutParams<'_>,
        expire_at_ms: u64,
    ) -> Result<Option<Vec<u8>>, KvWriteRefusal> {
        self.put_resolved(params, KvWriteExpiry::Absolute(expire_at_ms))
    }

    /// Replace the value and expiry of a row the table already holds, keeping
    /// the row's bound surrogate. Returns the old value. An absent row is not
    /// written and returns `None`. `expire_at_ms` is installed verbatim, as
    /// for [`KvEngine::put_with_absolute_expiry`]. A key and value over the
    /// row limit are refused and nothing is written.
    pub fn rewrite_with_absolute_expiry(
        &mut self,
        params: KvRewriteParams<'_>,
        expire_at_ms: u64,
    ) -> Result<Option<Vec<u8>>, KvWriteRefusal> {
        self.write_resolved(
            params,
            RowIdentity::KeepExisting,
            KvWriteExpiry::Absolute(expire_at_ms),
        )
    }

    /// Shared PUT body: insert/update the key under `rule`, maintaining the
    /// expiry wheel and both secondary and sorted indexes. `params.ttl_ms` is
    /// intentionally unused here — expiry is fully determined by `rule`.
    fn put_resolved(
        &mut self,
        params: KvPutParams<'_>,
        rule: KvWriteExpiry,
    ) -> Result<Option<Vec<u8>>, KvWriteRefusal> {
        let KvPutParams {
            database_id,
            tenant_id,
            collection,
            key,
            value,
            ttl_ms,
            now_ms,
            surrogate,
        } = params;
        require_bound(collection, surrogate)?;
        self.write_resolved(
            KvRewriteParams {
                database_id,
                tenant_id,
                collection,
                key,
                value,
                ttl_ms,
                now_ms,
            },
            RowIdentity::Bind(surrogate),
            rule,
        )
    }

    /// The write body shared by a bound put and a rewrite. A row over the
    /// row limit is refused before anything changes.
    fn write_resolved(
        &mut self,
        params: KvRewriteParams<'_>,
        identity: RowIdentity,
        rule: KvWriteExpiry,
    ) -> Result<Option<Vec<u8>>, KvWriteRefusal> {
        let KvRewriteParams {
            database_id,
            tenant_id,
            collection,
            key,
            value,
            ttl_ms: _,
            now_ms,
        } = params;
        KvRowTooLarge::check(collection, key, value)?;

        let tkey = table_key(database_id, tenant_id, collection);
        // Check identity before inspecting any existing row metadata or
        // mutating the expiry wheel / ordinal clock.
        self.check_table_identity(tkey, database_id, tenant_id, collection)?;
        // One probe serves the rewrite's presence check, old expiry cancellation,
        // and `KvWriteExpiry::Preserve` resolution.
        let old_meta = self.tables.get(&tkey).and_then(|t| t.get_entry_meta(key));
        if matches!(identity, RowIdentity::KeepExisting) && old_meta.is_none() {
            return Ok(None);
        }
        let expire_at = Self::resolve_write_expiry(old_meta.as_ref(), now_ms, rule);
        // Pre-reserve memory for a brand-new table before cancelling any old
        // expiry or mutating `hash_to_*` / `write_epochs` / `tables`.
        if !self.bypass_quota() {
            self.reserve_new_table_memory(tkey, database_id, tenant_id, collection)?;
        }
        self.register_table_identity(tkey, database_id, tenant_id, collection)?;

        let has_indexes = self.indexes.get(&tkey).is_some_and(|idx| !idx.is_empty());
        let old_expire = old_meta.and_then(|m| m.has_ttl.then_some(m.expire_at_ms));
        let ordinal = self.write_ordinal();

        // Cancel old expiry (before mutating the table).
        if let Some(old_ms) = old_expire {
            let composite = expiry_key(database_id, tenant_id, collection, key);
            self.expiry.cancel(&composite, old_ms);
        }

        // Fetch-or-create the table, bumping its write epoch — the single
        // chokepoint the aggregate result cache reads to detect this write.
        let table = self.table_for_write_or_create(tkey, database_id, tenant_id, collection)?;
        let old = match identity {
            RowIdentity::Bind(surrogate) => table.put(key, value, expire_at, surrogate, ordinal),
            RowIdentity::KeepExisting => table.rewrite(key, value, expire_at, ordinal),
        };
        self.recharge_table(tkey);

        // Schedule new expiry.
        if expire_at != NO_EXPIRY {
            let composite = expiry_key(database_id, tenant_id, collection, key);
            self.expiry.insert(composite, expire_at);
        }

        // Secondary index maintenance (zero-index fast path: skip entirely).
        let has_sorted = self.sorted_indexes.has_indexes(tkey);
        if has_indexes || has_sorted {
            let new_value_bytes: Vec<u8> = self
                .tables
                .get(&tkey)
                .and_then(|t| t.get(key, now_ms))
                .map(|v| v.to_vec())
                .unwrap_or_default();
            let old_fields = old
                .as_ref()
                .map(|v| extract_all_field_values_from_msgpack(v));

            if has_indexes {
                let new_fields = extract_all_field_values_from_msgpack(&new_value_bytes);
                let new_refs: Vec<(&str, &[u8])> = new_fields
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_slice()))
                    .collect();
                let old_refs: Option<Vec<(&str, &[u8])>> = old_fields
                    .as_ref()
                    .map(|f| f.iter().map(|(k, v)| (k.as_str(), v.as_slice())).collect());

                if let Some(idx_set) = self.indexes.get_mut(&tkey) {
                    idx_set.on_put(key, &new_refs, old_refs.as_deref());
                }
            }

            if has_sorted {
                let new_document = decode_document(&new_value_bytes);
                self.sorted_indexes.on_put(tkey, key, new_document.as_ref());
            }
        }

        Ok(old)
    }

    /// DELETE: remove key(s) at the current write ordinal. Returns count of
    /// keys actually deleted. Each removed version stays readable at an
    /// earlier ordinal. The removal is expiry-blind, so `_now_ms` does not
    /// decide it.
    pub fn delete(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
        keys: &[Vec<u8>],
        _now_ms: u64,
    ) -> usize {
        let tkey = table_key(database_id, tenant_id, collection);
        if !self.table_identity_matches(tkey, database_id, tenant_id, collection) {
            return 0;
        }
        let ordinal = self.write_ordinal();
        // Bump first (only touches `write_epochs`) so the subsequent `tables`
        // borrow stays disjoint from the `indexes` / `expiry` / `sorted_indexes`
        // accesses interleaved with it below.
        self.bump_write_epoch(tkey);
        let table = match self.tables.get_mut(&tkey) {
            Some(t) => t,
            None => return 0,
        };

        let mut count = 0;
        let has_indexes = self.indexes.get(&tkey).is_some_and(|s| !s.is_empty());
        let has_sorted = self.sorted_indexes.has_indexes(tkey);

        for key in keys {
            // Cancel expiry if the key had one.
            if let Some(meta) = table.get_entry_meta(key)
                && meta.has_ttl
            {
                let composite = expiry_key(database_id, tenant_id, collection, key);
                self.expiry.cancel(&composite, meta.expire_at_ms);
            }

            // Extract field values before deletion (for index cleanup).
            // Expiry-blind: `table.delete` below removes the row regardless of
            // expiry, so for a key whose TTL has elapsed but which the wheel has
            // not reaped yet, a `get(key, now_ms)` would return `None` and leave
            // its index entries stranded behind a successful DELETE.
            let old_fields = if has_indexes {
                table
                    .get_ignoring_expiry(key)
                    .map(extract_all_field_values_from_msgpack)
            } else {
                None
            };

            if table.delete(key, ordinal) {
                count += 1;

                // Clean up secondary indexes.
                if let Some(fields) = &old_fields
                    && let Some(idx_set) = self.indexes.get_mut(&tkey)
                {
                    let refs: Vec<(&str, &[u8])> = fields
                        .iter()
                        .map(|(k, v)| (k.as_str(), v.as_slice()))
                        .collect();
                    idx_set.on_delete(key, &refs);
                }

                // Clean up sorted indexes.
                if has_sorted {
                    self.sorted_indexes.on_delete(tkey, key);
                }
            }
        }
        self.recharge_table(tkey);
        count
    }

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

#[cfg(test)]
#[path = "engine_write_tests.rs"]
mod tests;
