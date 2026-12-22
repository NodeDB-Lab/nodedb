// SPDX-License-Identifier: BUSL-1.1

//! Durable tenant-id allocator for the `_system.tenant_id_hwm` table.
//!
//! Singleton table — one row keyed `"global"` holding the highest
//! tenant id ever allocated. The high-water-mark is monotonic: it is
//! advanced on every tenant write and never lowered by `DROP TENANT`,
//! so a tenant id is never reused for a different tenant across a drop
//! or a restart. This is the same durable-counter idiom the global
//! surrogate identity uses; see [`super::surrogate_hwm`].
//!
//! Auto-allocation derives the next id from the max of this counter
//! and the ids actually present in `_system.tenants`. A stored tenant the
//! counter does not cover, such as one a restored backup brings, then never
//! collides with a new allocation.

use redb::ReadableTable;

use super::types::{SystemCatalog, TENANTS, catalog_err};

/// Redb table: singleton `"global"` -> highest allocated tenant id (`u64`).
pub(super) const TENANT_ID_HWM: redb::TableDefinition<&str, u64> =
    redb::TableDefinition::new("_system.tenant_id_hwm");

/// Singleton row key.
pub(super) const HWM_KEY: &str = "global";

/// Lowest id handed to an auto-allocated tenant. `0` is the system
/// tenant and `1` is the bootstrap/default tenant; user tenants start
/// at `2` so neither reserved slot is ever handed out by allocation.
pub(crate) const FIRST_USER_TENANT_ID: u64 = 2;

impl SystemCatalog {
    /// Atomically allocate the next tenant id.
    ///
    /// Durable and monotonic: the returned id is strictly greater than
    /// every id previously allocated or currently stored, and the
    /// counter is never reused after a `DROP TENANT`. Self-heals on
    /// first use by taking the max of the stored hwm and the highest id
    /// in `_system.tenants`, so tenants created before this counter
    /// existed can never collide with a fresh allocation.
    pub fn allocate_tenant_id(&self) -> crate::Result<u64> {
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("tenant_id_hwm write txn", e))?;
        let next;
        {
            // Highest id currently materialised in the tenants table.
            let mut max_existing = 0u64;
            {
                let tenants = write_txn
                    .open_table(TENANTS)
                    .map_err(|e| catalog_err("open tenants", e))?;
                for entry in tenants
                    .range(..)
                    .map_err(|e| catalog_err("range tenants", e))?
                {
                    let (key, _) = entry.map_err(|e| catalog_err("read tenant", e))?;
                    if let Ok(id) = key.value().parse::<u64>() {
                        max_existing = max_existing.max(id);
                    }
                }
            }
            let mut hwm = write_txn
                .open_table(TENANT_ID_HWM)
                .map_err(|e| catalog_err("open tenant_id_hwm", e))?;
            let stored = hwm
                .get(HWM_KEY)
                .map_err(|e| catalog_err("get tenant_id_hwm", e))?
                .map(|v| v.value())
                .unwrap_or(0);
            let base = stored.max(max_existing).max(FIRST_USER_TENANT_ID - 1);
            next = base
                .checked_add(1)
                .ok_or_else(|| crate::Error::BadRequest {
                    detail: "tenant id space exhausted: cannot allocate past u64::MAX".into(),
                })?;
            hwm.insert(HWM_KEY, next)
                .map_err(|e| catalog_err("insert tenant_id_hwm", e))?;
        }
        write_txn
            .commit()
            .map_err(|e| catalog_err("tenant_id_hwm commit", e))?;
        Ok(next)
    }
}

#[cfg(test)]
#[path = "tenant_id_hwm_tests.rs"]
mod tests;
