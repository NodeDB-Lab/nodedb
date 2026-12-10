// SPDX-License-Identifier: BUSL-1.1

//! WASM instance pool: pre-warmed wasmtime instances per function.
//!
//! Creating a wasmtime Store + Instance is moderately expensive (~10μs).
//! The pool pre-warms a configurable number of instances per function
//! and recycles them after invocation.

use std::collections::HashMap;
use std::sync::Mutex;

use wasmtime::{Engine, Instance, Module, Store, StoreLimits, StoreLimitsBuilder};

/// Per-tenant WASM instance pool.
///
/// Keyed by function name. Each function has a bounded pool of pre-created
/// instances. When the pool is empty, a new instance is created on-demand.
/// Pool key: (tenant_id, function_name) for tenant isolation.
type PoolKey = (u64, String);

pub struct WasmInstancePool {
    engine: Engine,
    pools: Mutex<HashMap<PoolKey, Vec<PooledInstance>>>,
    pool_size: usize,
}

/// A pooled wasmtime instance with its Store.
///
/// Store carries fuel + memory limits and is reset between invocations.
pub struct PooledInstance {
    pub store: Store<StoreLimits>,
    pub instance: Instance,
}

fn build_store_limits(memory_bytes: usize) -> StoreLimits {
    // `StoreLimitsBuilder::new().build()` leaves memory unlimited (`None`).
    // Clamp `0` to `1` so a zero-byte request enforces a minimal ceiling.
    StoreLimitsBuilder::new()
        .memory_size(memory_bytes.max(1))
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

    /// Acquire an instance for the given tenant+function. Takes from pool or creates new.
    pub fn acquire(
        &self,
        tenant_id: u64,
        func_name: &str,
        module: &Module,
        fuel: u64,
        memory_bytes: usize,
    ) -> crate::Result<PooledInstance> {
        let key = (tenant_id, func_name.to_string());
        {
            let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(pool) = pools.get_mut(&key)
                && let Some(mut inst) = pool.pop()
            {
                inst.store
                    .set_fuel(fuel)
                    .map_err(|e| crate::Error::Internal {
                        detail: format!("failed to set WASM fuel: {e}"),
                    })?;
                *inst.store.data_mut() = build_store_limits(memory_bytes);
                return Ok(inst);
            }
        }
        self.create_instance(module, fuel, memory_bytes)
    }

    /// Return an instance to the pool after use.
    pub fn release(&self, tenant_id: u64, func_name: &str, instance: PooledInstance) {
        let key = (tenant_id, func_name.to_string());
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        let pool = pools.entry(key).or_default();
        if pool.len() < self.pool_size {
            pool.push(instance);
        }
    }

    /// Pre-warm the pool for a tenant+function.
    pub fn warm(
        &self,
        tenant_id: u64,
        func_name: &str,
        module: &Module,
        fuel: u64,
        memory_bytes: usize,
        count: usize,
    ) -> crate::Result<()> {
        let mut instances = Vec::with_capacity(count);
        for _ in 0..count {
            instances.push(self.create_instance(module, fuel, memory_bytes)?);
        }
        let key = (tenant_id, func_name.to_string());
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        let pool = pools.entry(key).or_default();
        pool.extend(instances);
        Ok(())
    }

    /// Remove all pooled instances for a tenant+function (on DROP FUNCTION).
    pub fn evict(&self, tenant_id: u64, func_name: &str) {
        let key = (tenant_id, func_name.to_string());
        let mut pools = self.pools.lock().unwrap_or_else(|p| p.into_inner());
        pools.remove(&key);
    }

    fn create_instance(
        &self,
        module: &Module,
        fuel: u64,
        memory_bytes: usize,
    ) -> crate::Result<PooledInstance> {
        let mut store = Store::new(&self.engine, build_store_limits(memory_bytes));
        store.limiter(|lim| lim);
        store.set_fuel(fuel).map_err(|e| crate::Error::Internal {
            detail: format!("failed to set WASM fuel: {e}"),
        })?;

        // WASI restrictions: no imports provided → pure compute only.
        // Any attempt to call filesystem/network/clock functions will trap.
        let instance =
            Instance::new(&mut store, module, &[]).map_err(|e| crate::Error::BadRequest {
                detail: format!("WASM instantiation failed: {e}"),
            })?;

        Ok(PooledInstance { store, instance })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pool_creates() {
        let mut config = wasmtime::Config::new();
        config.consume_fuel(true);
        let engine = Engine::new(&config).unwrap();
        let pool = WasmInstancePool::new(engine, 4);
        assert_eq!(pool.pool_size, 4);
    }

    #[test]
    fn memory_limits_enforced_for_zero_and_recycled_instances() {
        // Minimal module: (memory 0) and exported func g() -> i32 { memory.grow(1) }
        const GROW_WASM: &[u8] = &[
            0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // magic + version
            0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f, // type: () -> i32
            0x03, 0x02, 0x01, 0x00, // func section
            0x05, 0x03, 0x01, 0x00, 0x00, // memory: min 0 pages
            0x07, 0x05, 0x01, 0x01, b'g', 0x00, 0x00, // export "g" -> func 0
            0x0a, 0x08, 0x01, 0x06, 0x00, 0x41, 0x01, 0x40, 0x00, 0x0b, // code
        ];

        let mut config = wasmtime::Config::new();
        config.consume_fuel(true);
        let engine = Engine::new(&config).unwrap();
        let module = Module::new(&engine, GROW_WASM).unwrap();
        let pool = WasmInstancePool::new(engine, 4);

        // `memory_bytes == 0` must enforce minimal ceiling, never unlimited.
        let mut zero_inst = pool.acquire(1, "grow", &module, 100_000, 0).unwrap();
        let grow = zero_inst
            .instance
            .get_typed_func::<(), i32>(&mut zero_inst.store, "g")
            .unwrap();
        assert_eq!(grow.call(&mut zero_inst.store, ()).unwrap(), -1);

        // First acquire with 2 pages (128 KiB): growing 1 page succeeds (returns 0).
        let mut inst = pool
            .acquire(2, "grow", &module, 100_000, 2 * 65_536)
            .unwrap();
        let grow = inst
            .instance
            .get_typed_func::<(), i32>(&mut inst.store, "g")
            .unwrap();
        assert_eq!(grow.call(&mut inst.store, ()).unwrap(), 0);
        pool.release(2, "grow", inst);

        // Re-acquire recycled instance with a smaller limit (1 page = 64 KiB):
        // growing a 2nd page must fail (-1) because StoreLimits was updated.
        let mut recycled = pool.acquire(2, "grow", &module, 100_000, 65_536).unwrap();
        let grow = recycled
            .instance
            .get_typed_func::<(), i32>(&mut recycled.store, "g")
            .unwrap();
        assert_eq!(grow.call(&mut recycled.store, ()).unwrap(), -1);
    }
}
