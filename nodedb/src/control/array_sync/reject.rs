// SPDX-License-Identifier: BUSL-1.1

//! Build outbound [`ArrayRejectMsg`] frames, and map a typed engine error to
//! its reject reason.

use nodedb_array::sync::hlc::Hlc;
use nodedb_types::sync::wire::array::{ArrayRejectMsg, ArrayRejectReason};

use crate::bridge::envelope::ErrorCode;
use crate::control::server::sync::refusal::{
    is_retryable_dispatch_error, is_unknown_commit_outcome,
};

/// Build an [`ArrayRejectMsg`] for a rejected inbound op.
///
/// `op_hlc` is the HLC of the offending op. `reason` is a structured code.
/// `detail` is a human-readable explanation.
pub fn build_reject(
    array: &str,
    op_hlc: Hlc,
    reason: ArrayRejectReason,
    detail: impl Into<String>,
) -> ArrayRejectMsg {
    ArrayRejectMsg {
        array: array.to_owned(),
        op_hlc_bytes: op_hlc.to_bytes(),
        reason,
        detail: detail.into(),
    }
}

/// Build the reject for an op the engine path failed with `error`.
///
/// The reason comes from the typed error through
/// [`reason_for_engine_error`]. `context` names the failed step in `detail`.
pub fn engine_reject(
    array: &str,
    op_hlc: Hlc,
    context: &str,
    error: &crate::Error,
) -> ArrayRejectMsg {
    build_reject(
        array,
        op_hlc,
        reason_for_engine_error(error),
        format!("{context}: {error}"),
    )
}

/// The reject reason for an engine-path error, read from its type alone.
///
/// - `PermissionDenied`: an authorization denial.
/// - `EngineUnavailable`: the shared sync classifier finds the error
///   retryable, or the commit outcome is unknown. Array apply dedups by
///   HLC, so a re-send of an op that did commit is a no-op.
/// - `EngineRefused`: every other error, which the same bytes reproduce.
pub fn reason_for_engine_error(error: &crate::Error) -> ArrayRejectReason {
    if is_authorization_denial(error) {
        return ArrayRejectReason::PermissionDenied;
    }
    if is_retryable_dispatch_error(error) || is_unknown_commit_outcome(error) {
        return ArrayRejectReason::EngineUnavailable;
    }
    ArrayRejectReason::EngineRefused
}

fn is_authorization_denial(error: &crate::Error) -> bool {
    matches!(
        error,
        crate::Error::RejectedAuthz { .. }
            | crate::Error::DataPlane(ErrorCode::RejectedAuthz { .. })
    )
}

#[cfg(test)]
#[path = "reject_tests.rs"]
mod tests;
