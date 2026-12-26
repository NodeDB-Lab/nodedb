// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::types::RequestId;

#[test]
fn only_the_out_of_fuel_trap_is_fuel_exhaustion() {
    assert!(is_fuel_exhausted(&wasmtime::Error::new(
        wasmtime::Trap::OutOfFuel
    )));
    // Text that mentions fuel is not the trap.
    assert!(!is_fuel_exhausted(&wasmtime::Error::msg(
        "function fuel_price trapped"
    )));
    assert!(!is_fuel_exhausted(&wasmtime::Error::new(
        wasmtime::Trap::MemoryOutOfBounds
    )));
}

#[test]
fn a_fuel_trap_names_the_request_that_ran_it() {
    let err = wasmtime::Error::new(wasmtime::Trap::OutOfFuel);
    let mapped = trap_to_error(err, "f", RequestId::new(7));
    assert!(matches!(
        mapped,
        crate::Error::DeadlineExceeded { request_id } if request_id == RequestId::new(7)
    ));
}
