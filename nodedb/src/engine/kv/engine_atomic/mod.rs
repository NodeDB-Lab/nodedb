// SPDX-License-Identifier: BUSL-1.1

pub mod ops;
#[cfg(test)]
mod tests;
pub mod types;

pub use types::{
    AtomicError, AtomicImageGate, AtomicKeyCtx, CasResult, GetSetResult, IncrStep, Incremented,
    admit_any,
};
