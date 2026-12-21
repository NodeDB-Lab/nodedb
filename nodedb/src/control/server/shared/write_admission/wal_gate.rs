// SPDX-License-Identifier: BUSL-1.1

//! Write-admission gate for a WAL latched read-only after an out-of-space or
//! durability failure.
//!
//! Reads and already-ordered follower applies do not consult this gate so
//! committed data stays readable while new writes fail fast at admission until
//! restart.

use crate::control::state::SharedState;

/// Refuse a write when this node's WAL has latched read-only until restart.
pub(crate) fn check_wal_writable(state: &SharedState) -> crate::Result<()> {
    state.wal.check_writable()
}

#[cfg(test)]
#[path = "wal_gate_tests.rs"]
mod tests;
