use super::*;

#[test]
fn compile_keeps_no_module() {
    let runtime = WasmRuntime::new().expect("runtime");
    runtime
        .compile(b"\0asm\x01\0\0\0")
        .expect("empty module compiles");
    assert_eq!(runtime.cached_module_count(), 0);
}

#[test]
fn sha256_deterministic() {
    let h1 = sha256(b"hello");
    let h2 = sha256(b"hello");
    assert_eq!(h1, h2);
}

#[test]
fn sha256_different_inputs() {
    let h1 = sha256(b"hello");
    let h2 = sha256(b"world");
    assert_ne!(h1, h2);
}

#[test]
fn hex_encoding() {
    let hex = sha256_hex(b"test");
    assert_eq!(hex.len(), 64); // 32 bytes = 64 hex chars
}

#[test]
fn runtime_creates() {
    let rt = WasmRuntime::new().unwrap();
    assert_eq!(rt.cached_module_count(), 0);
}

#[test]
fn shared_runtime_reuses_one_instance() {
    let a = WasmRuntime::shared().unwrap();
    let b = WasmRuntime::shared().unwrap();
    assert!(Arc::ptr_eq(&a, &b));
}

#[test]
fn the_compile_cache_stays_bounded() {
    let runtime = WasmRuntime::new().expect("runtime");
    for n in 0..(MAX_CACHED_MODULES + 8) {
        // An empty module with one custom section, distinct by its payload.
        let mut bytes = b"\0asm\x01\0\0\0".to_vec();
        bytes.extend_from_slice(&[0, 3, 1, b'x', n as u8]);
        runtime.get_or_compile(&bytes).expect("compiles");
    }
    assert_eq!(runtime.cached_module_count(), MAX_CACHED_MODULES);
}
