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
    /// configured default capacity: the slot array. The overflow pool of a new
    /// table holds no memory, and `recharge_table` charges it as it grows.
    pub(in crate::engine::kv) fn initial_table_bytes(&self) -> usize {
        let capacity = self.default_capacity.next_power_of_two().max(4);
        capacity.saturating_mul(std::mem::size_of::<Option<KvEntry>>())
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
#[path = "memory_tests.rs"]
mod tests;
