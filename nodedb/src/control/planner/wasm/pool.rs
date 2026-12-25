// SPDX-License-Identifier: BUSL-1.1

//! WASM instance pool: pre-warmed wasmtime instances per function.
//!
//! An instance runs one invocation and is dropped. Linear memory, globals and
//! tables a call changed cannot all be restored, so none is reused.

use std::collections::HashMap;
use std::sync::Mutex;

use wasmtime::{Engine, Instance, Module, Store, StoreLimits, StoreLimitsBuilder};

use super::config::{MAX_TABLE_ELEMENTS, MAX_TABLES};
use crate::types::{DatabaseId, TenantId};

/// The function and module a warm instance was built from. A replaced module
/// has a new hash, so it never gets an instance of the old one.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct PoolKey {
    pub database_id: DatabaseId,
    pub tenant_id: TenantId,
    pub function: String,
    pub module_hash: String,
}

/// Bounded set of unused pre-created instances per [`PoolKey`].
pub struct WasmInstancePool {
    engine: Engine,
    pools: Mutex<HashMap<PoolKey, Vec<PooledInstance>>>,
    pool_size: usize,
}

/// An unused wasmtime instance with its `Store`.
pub struct PooledInstance {
    pub store: Store<StoreLimits>,
    pub instance: Instance,
}

fn build_store_limits(memory_bytes: usize) -> StoreLimits {
    // `StoreLimitsBuilder::new().build()` leaves memory unlimited (`None`).
    // Clamp `0` to `1` so a zero-byte request enforces a minimal ceiling.
    StoreLimitsBuilder::new()
        .memory_size(memory_bytes.max(1))
        .memories(1)
        .tables(MAX_TABLES as usize)
        .table_elements(MAX_TABLE_ELEMENTS as usize)
        .build()
}

impl WasmInstancePool {
    pub fn new(engine: Engine, pool_size: usize) -> Self {
        Self {
            engine,
            pools: Mutex::new(HashMap::new()),
            pool_size,
        }
    }

    /// Take an unused instance for `key`, or create one.
    pub fn acquire(
        &self,
        key: &PoolKey,
        module: &Module,
        fuel: u64,
        memory_bytes: usize,
    ) -> crate::Result<PooledInstance> {
        let warm = self
            .pools
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(key)
            .and_then(Vec::pop);
        let Some(mut instance) = warm else {
            return self.create_instance(module, fuel, memory_bytes);
        };
        set_fuel(&mut instance.store, fuel)?;
        *instance.store.data_mut() = build_store_limits(memory_bytes);
        Ok(instance)
    }

    /// Pre-warm up to `count` instances for `key`, capped at the pool size.
    pub fn warm(
        &self,
        key: &PoolKey,
        module: &Module,
        fuel: u64,
        memory_bytes: usize,
        count: usize,
    ) -> crate::Result<()> {
        let missing = {
            let pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
            let current = pools.get(key).map_or(0, Vec::len);
            self.pool_size.saturating_sub(current).min(count)
        };
        if missing == 0 {
            return Ok(());
        }
        let mut instances = Vec::with_capacity(missing);
        for _ in 0..missing {
            instances.push(self.create_instance(module, fuel, memory_bytes)?);
        }
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        let pool = pools.entry(key.clone()).or_default();
        let room = self.pool_size.saturating_sub(pool.len());
        pool.extend(instances.into_iter().take(room));
        Ok(())
    }

    /// Number of unused instances held for `key`.
    pub fn warm_count(&self, key: &PoolKey) -> usize {
        self.pools
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(key)
            .map_or(0, Vec::len)
    }

    /// Drop every instance of one function, across its module versions.
    pub fn evict(&self, database_id: DatabaseId, tenant_id: TenantId, function: &str) {
        self.pools
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .retain(|key, _| {
                key.database_id != database_id
                    || key.tenant_id != tenant_id
                    || key.function != function
            });
    }

    fn create_instance(
        &self,
        module: &Module,
        fuel: u64,
        memory_bytes: usize,
    ) -> crate::Result<PooledInstance> {
        let mut store = Store::new(&self.engine, build_store_limits(memory_bytes));
        store.limiter(|lim| lim);
        set_fuel(&mut store, fuel)?;

        // WASI restrictions: no imports provided → pure compute only.
        // A module that names an import fails here, and DDL refuses it first.
        let instance =
            Instance::new(&mut store, module, &[]).map_err(|e| crate::Error::BadRequest {
                detail: format!("WASM instantiation failed: {e}"),
            })?;
        Ok(PooledInstance { store, instance })
    }
}

fn set_fuel(store: &mut Store<StoreLimits>, fuel: u64) -> crate::Result<()> {
    store.set_fuel(fuel).map_err(|e| crate::Error::Internal {
        detail: format!("failed to set WASM fuel: {e}"),
    })
}

#[cfg(test)]
#[path = "pool_tests.rs"]
mod tests;
