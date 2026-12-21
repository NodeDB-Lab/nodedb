// SPDX-License-Identifier: BUSL-1.1

//! The budget a Calvin request carries to the sequencer leader.
//!
//! A Calvin submit belongs to the statement that issued it. The sequencer
//! leader works on it only as long as the statement waits. The budget is
//! what is left of the statement's deadline, never the node default.

use crate::bridge::envelope::ErrorCode;

/// The milliseconds left to `deadline`, for a request about to go out.
///
/// A spent budget refuses the request before it goes out. Nothing was
/// submitted, so the refusal is definite.
pub(crate) fn budget_ms_until(deadline: tokio::time::Instant) -> crate::Result<u64> {
    match nodedb_cluster::rpc_codec::remaining_budget_ms(deadline) {
        0 => Err(crate::Error::DataPlane(ErrorCode::ExpiredBeforeExecution)),
        ms => Ok(ms),
    }
}

#[cfg(test)]
#[path = "budget_tests.rs"]
mod tests;
