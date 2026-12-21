use super::*;

#[test]
fn fuel_exhaustion_detection() {
    // Simulate a fuel error message pattern.
    let err = wasmtime::Error::msg("all fuel consumed by WebAssembly");
    assert!(is_fuel_exhausted(&err));
}

#[test]
fn non_fuel_error() {
    let err = wasmtime::Error::msg("memory access out of bounds");
    assert!(!is_fuel_exhausted(&err));
}
