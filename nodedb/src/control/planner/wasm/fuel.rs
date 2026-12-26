// SPDX-License-Identifier: BUSL-1.1

//! Fuel and memory limit enforcement for WASM UDFs.
//!
//! Fuel metering: each WASM instruction consumes fuel. When fuel hits zero,
//! execution traps with DEADLINE_EXCEEDED. This prevents infinite loops
//! and runaway computation in user-submitted WASM code.

/// Check if a wasmtime error is a fuel exhaustion trap.
pub fn is_fuel_exhausted(err: &wasmtime::Error) -> bool {
    matches!(
        err.downcast_ref::<wasmtime::Trap>(),
        Some(wasmtime::Trap::OutOfFuel)
    )
}

/// Convert a wasmtime trap to a NodeDbError for the request that ran it.
pub fn trap_to_error(
    err: wasmtime::Error,
    func_name: &str,
    request_id: crate::types::RequestId,
) -> crate::Error {
    if is_fuel_exhausted(&err) {
        crate::Error::DeadlineExceeded { request_id }
    } else {
        crate::Error::BadRequest {
            detail: format!("WASM UDF '{func_name}' execution failed: {err}"),
        }
    }
}

#[cfg(test)]
#[path = "fuel_tests.rs"]
mod tests;
