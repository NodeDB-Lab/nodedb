// SPDX-License-Identifier: BUSL-1.1

//! The deadline a leader-side hook works to for a forwarded request.

use nodedb_cluster::TypedClusterError;
use nodedb_cluster::rpc_codec::forwarded_deadline;

use crate::bridge::envelope::ErrorCode;
use crate::control::cluster::execution_error_wire::execution_error_to_typed;

/// The deadline for a forwarded request that carries `deadline_remaining_ms`.
///
/// A spent budget refuses the request before it runs. The refusal is
/// `ExpiredBeforeExecution`, so the coordinator reports a definite refusal,
/// never an unknown outcome.
pub(crate) fn hook_deadline(
    deadline_remaining_ms: u64,
) -> Result<tokio::time::Instant, TypedClusterError> {
    match forwarded_deadline(deadline_remaining_ms) {
        Some(deadline) => Ok(deadline),
        None => Err(execution_error_to_typed(crate::Error::DataPlane(
            ErrorCode::ExpiredBeforeExecution,
        ))),
    }
}

#[cfg(test)]
#[path = "forwarded_budget_tests.rs"]
mod tests;
