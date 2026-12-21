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
