use super::*;

/// (memory 0), exported `g() -> i32 { memory.grow(1) }`.
const GROW_WASM: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, // magic + version
    0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f, // type: () -> i32
    0x03, 0x02, 0x01, 0x00, // func section
    0x05, 0x03, 0x01, 0x00, 0x00, // memory: min 0 pages
    0x07, 0x05, 0x01, 0x01, b'g', 0x00, 0x00, // export "g" -> func 0
    0x0a, 0x08, 0x01, 0x06, 0x00, 0x41, 0x01, 0x40, 0x00, 0x0b, // code
];

fn pool() -> (WasmInstancePool, Module) {
    let mut config = wasmtime::Config::new();
    config.consume_fuel(true);
    let engine = Engine::new(&config).expect("engine");
    let module = Module::new(&engine, GROW_WASM).expect("module");
    (WasmInstancePool::new(engine, 2), module)
}

fn key(database: u64, hash: &str) -> PoolKey {
    PoolKey {
        database_id: DatabaseId::new(database),
        tenant_id: TenantId::new(1),
        function: "grow".into(),
        module_hash: hash.into(),
    }
}

fn grow(mut instance: PooledInstance) -> i32 {
    instance
        .instance
        .get_typed_func::<(), i32>(&mut instance.store, "g")
        .expect("export")
        .call(&mut instance.store, ())
        .expect("call")
}

#[test]
fn a_zero_memory_limit_is_a_limit() {
    let (pool, module) = pool();
    let instance = pool
        .acquire(&key(1, "a"), &module, 100_000, 0)
        .expect("acquire");
    assert_eq!(grow(instance), -1);
}

#[test]
fn a_warm_instance_serves_only_its_database_and_module() {
    let (pool, module) = pool();
    pool.warm(&key(1, "a"), &module, 100_000, 65_536, 8)
        .expect("warm");
    assert_eq!(pool.warm_count(&key(1, "a")), 2, "capped at the pool size");
    assert_eq!(pool.warm_count(&key(2, "a")), 0);
    assert_eq!(pool.warm_count(&key(1, "b")), 0);
}

#[test]
fn a_used_instance_does_not_return() {
    let (pool, module) = pool();
    let key = key(1, "a");
    pool.warm(&key, &module, 100_000, 65_536, 1).expect("warm");
    let used = pool
        .acquire(&key, &module, 100_000, 65_536)
        .expect("acquire");
    assert_eq!(grow(used), 0);
    assert_eq!(pool.warm_count(&key), 0);
    // A second call starts with no grown page, so one page grows again.
    let fresh = pool
        .acquire(&key, &module, 100_000, 65_536)
        .expect("acquire");
    assert_eq!(grow(fresh), 0);
}

#[test]
fn evict_drops_every_version_of_one_function_in_one_database() {
    let (pool, module) = pool();
    for k in [key(1, "a"), key(1, "b"), key(2, "a")] {
        pool.warm(&k, &module, 100_000, 65_536, 1).expect("warm");
    }
    pool.evict(DatabaseId::new(1), TenantId::new(1), "grow");
    assert_eq!(pool.warm_count(&key(1, "a")), 0);
    assert_eq!(pool.warm_count(&key(1, "b")), 0);
    assert_eq!(pool.warm_count(&key(2, "a")), 1);
}
