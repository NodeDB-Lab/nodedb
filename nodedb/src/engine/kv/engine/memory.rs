// SPDX-License-Identifier: BUSL-1.1

//! KV memory accounting against the node's memory governor.
//!
//! Each table's resident bytes (slot arrays, overflow pool, live entries,
//! and ended versions) are charged to the governor's KV budget, under the
//! table's database and tenant. The charge follows the table in steps of
//! [`KV_CHARGE_STEP_BYTES`], so a write pays for a recharge only when the
//! table drifts a full step from its charge. The governor's KV limit is the
//! budget a write is refused against.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_mem::{EngineId, MemoryGovernor, ReservationToken};
use nodedb_types::{DatabaseId, TenantId};

use super::KvEngine;
use crate::engine::kv::entry::KvEntry;
use crate::engine::kv::slab::SLAB_INITIAL_BYTES;
use crate::engine::kv::write_refusal::KvMemoryQuotaExceeded;

/// Drift between a table's resident bytes and its charge that triggers a
/// recharge.
const KV_CHARGE_STEP_BYTES: usize = 64 * 1024;

/// One table's live charge.
struct TableCharge {
    charged: usize,
    _token: ReservationToken,
}

/// Governor handle and per-table charges.
#[derive(Default)]
pub(in crate::engine::kv) struct KvMemory {
    governor: Option<Arc<MemoryGovernor>>,
    charges: HashMap<u64, TableCharge>,
    /// When `true`, new-table allocation skips `try_reserve` (used by WAL
    /// replay so recovery never fails on a tenant or engine memory cap).
    bypass_quota: bool,
}

impl KvEngine {
    /// Charge every table's resident bytes to `governor`'s KV budget, and
    /// refuse a write once that budget is exhausted.
    pub fn attach_governor(&mut self, governor: Arc<MemoryGovernor>) {
        self.memory.charges.clear();
        self.memory.governor = Some(governor);
        let tables: Vec<u64> = self.tables.keys().copied().collect();
        for tkey in tables {
            self.recharge_table(tkey);
        }
    }

    /// Whether the governor's KV budget is exhausted. A write handler refuses
    /// a new write with a retriable error while it is. An engine with no
    /// governor has no budget.
    pub fn is_over_budget(&self) -> bool {
        self.memory.governor.as_ref().is_some_and(|governor| {
            let budget = governor.budget(EngineId::Kv);
            budget.allocated() > budget.limit()
        })
    }

    /// Bring `tkey`'s charge in line with its resident bytes. A table that
    /// no longer exists releases its charge.
    pub(in crate::engine::kv) fn recharge_table(&mut self, tkey: u64) {
        let Some(governor) = self.memory.governor.clone() else {
            return;
        };
        let bytes = self.tables.get(&tkey).map_or(0, |table| table.mem_usage());
        if bytes == 0 {
            self.memory.charges.remove(&tkey);
            return;
        }
        if let Some(current) = self.memory.charges.get(&tkey)
            && current.charged.abs_diff(bytes) < KV_CHARGE_STEP_BYTES
        {
            return;
        }
        let (Some(tenant), Some(database)) = (
            self.hash_to_tenant.get(&tkey).copied(),
            self.hash_to_database.get(&tkey).copied(),
        ) else {
            return;
        };
        // Release the prior charge first, so a recharge never counts the
        // table twice.
        self.memory.charges.remove(&tkey);
        let token = governor.charge(database, TenantId::new(tenant), EngineId::Kv, bytes);
        self.memory.charges.insert(
            tkey,
            TableCharge {
                charged: bytes,
                _token: token,
            },
        );
    }

    /// Initial footprint of a newly allocated `KvHashTable` with this engine's
    /// configured default capacity.
    pub(in crate::engine::kv) fn initial_table_bytes(&self) -> usize {
        let capacity = self.default_capacity.next_power_of_two().max(4);
        let slots = capacity.saturating_mul(std::mem::size_of::<Option<KvEntry>>());
        slots.saturating_add(SLAB_INITIAL_BYTES)
    }

    /// Whether live new-table creation currently skips quota reservation.
    pub(in crate::engine::kv) fn bypass_quota(&self) -> bool {
        self.memory.bypass_quota
    }

    /// Run `f` without pre-allocation quota checks on new KV tables.
    ///
    /// Used by WAL replay and crash recovery so committed records are always
    /// replayed even if a tenant's or engine's memory budget is currently full.
    pub(crate) fn without_table_quota<R>(&mut self, f: impl FnOnce(&mut Self) -> R) -> R {
        let prev = self.memory.bypass_quota;
        self.memory.bypass_quota = true;
        let out = f(self);
        self.memory.bypass_quota = prev;
        out
    }

    /// Reserve the initial footprint of a new KV table before allocating it.
    ///
    /// If `tkey` already exists or no governor is attached, returns `Ok(())`.
    /// On success, stores the token in `self.memory.charges` immediately so
    /// `recharge_table` sees the table as already charged and does not
    /// double-count it. On denial, returns [`KvMemoryQuotaExceeded`] without
    /// allocating the table.
    pub(in crate::engine::kv) fn reserve_new_table_memory(
        &mut self,
        tkey: u64,
        database_id: u64,
        tenant_id: u64,
        collection: &str,
    ) -> Result<(), KvMemoryQuotaExceeded> {
        if self.tables.contains_key(&tkey) || self.memory.charges.contains_key(&tkey) {
            return Ok(());
        }
        let Some(governor) = self.memory.governor.clone() else {
            return Ok(());
        };
        let bytes = self.initial_table_bytes();
        match governor.try_reserve(
            DatabaseId::new(database_id),
            TenantId::new(tenant_id),
            EngineId::Kv,
            bytes,
        ) {
            Ok(token) => {
                self.memory.charges.insert(
                    tkey,
                    TableCharge {
                        charged: bytes,
                        _token: token,
                    },
                );
                Ok(())
            }
            Err(mem_err) => Err(KvMemoryQuotaExceeded {
                database_id,
                tenant_id,
                collection: collection.to_string(),
                detail: mem_err.to_string(),
            }),
        }
    }

    /// Release `tkey`'s charge. Called when the table is removed.
    pub(in crate::engine::kv) fn release_table(&mut self, tkey: u64) {
        self.memory.charges.remove(&tkey);
    }
}

#[cfg(test)]
mod tests {
    use nodedb_mem::{EngineLimits, GovernorConfig};

    use super::*;
    use crate::engine::kv::KvPutParams;
    use crate::engine::kv::test_support::row_surrogate;

    fn governor(limit: usize) -> Arc<MemoryGovernor> {
        Arc::new(
            MemoryGovernor::new(GovernorConfig {
                global_ceiling: limit * EngineId::ALL.len(),
                engine_limits: EngineLimits::uniform(limit),
            })
            .expect("valid governor config"),
        )
    }

    fn put(e: &mut KvEngine, key: &[u8], value: &[u8]) {
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key,
            value,
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: row_surrogate(key),
        })
        .expect("a bound row writes");
    }

    #[test]
    fn writes_charge_the_governor_and_a_dropped_table_releases() {
        let gov = governor(1 << 30);
        let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
        e.attach_governor(Arc::clone(&gov));
        assert_eq!(gov.budget(EngineId::Kv).allocated(), 0);
        put(&mut e, b"k", b"v");
        assert!(gov.budget(EngineId::Kv).allocated() > 0);
        e.purge_collection(0, 1, "c");
        assert_eq!(
            gov.budget(EngineId::Kv).allocated(),
            0,
            "a dropped table releases"
        );
    }

    #[test]
    fn an_exhausted_budget_refuses_new_table_before_allocation() {
        let gov = governor(1);
        let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
        e.attach_governor(Arc::clone(&gov));
        let err = e
            .put(KvPutParams {
                database_id: 0,
                tenant_id: 1,
                collection: "c",
                key: b"k",
                value: b"v",
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: row_surrogate(b"k"),
            })
            .expect_err("1-byte engine budget must refuse before allocation");
        assert!(matches!(
            err,
            crate::engine::kv::KvWriteRefusal::MemoryQuotaExceeded(_)
        ));
        assert_eq!(gov.budget(EngineId::Kv).allocated(), 0);
        assert!(e.tables.is_empty());
    }

    #[test]
    fn tenant_quota_rejects_new_table_without_affecting_other_tenant_and_releases_on_drop() {
        let gov = governor(1 << 26); // 64 MiB shared engine budget
        let db = DatabaseId::new(0);
        let mut e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
        e.attach_governor(Arc::clone(&gov));

        let table_bytes = e.initial_table_bytes();
        // Cap tenant 1 so one table fits, a second does not.
        gov.set_tenant_memory_limit(db, TenantId::new(1), table_bytes + 1024);

        put(&mut e, b"k1", b"v1");
        assert_eq!(e.tables.len(), 1);
        assert!(gov.is_tenant_over_budget(db, TenantId::new(1), table_bytes));

        let err = e
            .put(KvPutParams {
                database_id: 0,
                tenant_id: 1,
                collection: "c2",
                key: b"k2",
                value: b"v2",
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: row_surrogate(b"k2"),
            })
            .expect_err("second table must exceed tenant 1 quota");
        assert!(matches!(
            err,
            crate::engine::kv::KvWriteRefusal::MemoryQuotaExceeded(_)
        ));
        assert_eq!(e.tables.len(), 1, "rejected table must not be allocated");

        // Tenant 2 is unaffected.
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 2,
            collection: "other",
            key: b"k",
            value: b"v",
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: row_surrogate(b"k"),
        })
        .expect("tenant 2 must succeed");
        assert_eq!(e.tables.len(), 2);

        // Dropping tenant 1's table frees its budget so it can create c2.
        e.purge_collection(0, 1, "c");
        assert!(!gov.is_tenant_over_budget(db, TenantId::new(1), table_bytes));
        e.put(KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c2",
            key: b"k2",
            value: b"v2",
            ttl_ms: 0,
            now_ms: 1_000,
            surrogate: row_surrogate(b"k2"),
        })
        .expect("tenant 1 can create a new table after purge");
        assert_eq!(e.tables.len(), 2);
    }

    #[test]
    fn initial_table_bytes_matches_fresh_table_mem_usage() {
        let e = KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024);
        let fresh = crate::engine::kv::hash_table::KvHashTable::new(16, 0.75, 4, 64);
        assert_eq!(e.initial_table_bytes(), fresh.mem_usage());
    }
}
