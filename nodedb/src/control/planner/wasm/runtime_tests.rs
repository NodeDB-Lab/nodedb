use super::*;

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
