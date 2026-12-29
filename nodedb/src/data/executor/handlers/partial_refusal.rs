// SPDX-License-Identifier: BUSL-1.1

//! The answer a handler gives when it refuses after part of its write landed.
//!
//! A definite refusal code claims nothing applied. On one, the Control Plane
//! writes an abort marker for the request's WAL records, and recovery skips
//! them. A handler whose refusal follows a landed write must answer with a
//! code that keeps the records, or recovery drops the part that landed.

use crate::bridge::envelope::{ErrorCode, Response, WriteSetEntry};
use crate::control::server::dispatch_utils::write_definitely_not_applied;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// The refusal of a handler that committed the rows `landed` names before
    /// it refused. The rows stay in storage, so the refusal carries their
    /// write-set entries and the Control Plane journals them like the rows of
    /// an accepted write.
    pub(in crate::data::executor) fn refusal_with_landed_rows(
        &self,
        task: &ExecutionTask,
        code: ErrorCode,
        landed: Vec<WriteSetEntry>,
    ) -> Response {
        let mut response = self.response_error(task, code);
        response.write_set = landed;
        response
    }
}

/// `code` as a refusal that follows a landed write.
///
/// A definite code becomes `Internal`, which keeps the request's records
/// for replay. Any other code already keeps them and passes through.
pub(in crate::data::executor) fn refusal_after_partial_apply(code: ErrorCode) -> ErrorCode {
    if write_definitely_not_applied(&code) {
        ErrorCode::Internal {
            detail: format!("refused after part of the write applied, which stays: {code:?}"),
        }
    } else {
        code
    }
}

/// `code` from a handler that commits row by row, after `rows_landed` rows
/// committed. With no row landed, `code` passes through.
pub(in crate::data::executor) fn refusal_after_rows(
    rows_landed: u64,
    code: impl Into<ErrorCode>,
) -> ErrorCode {
    let code = code.into();
    if rows_landed > 0 {
        refusal_after_partial_apply(code)
    } else {
        code
    }
}

/// `code` from a handler that put back every change its write made.
///
/// Nothing of the write stays, so the answer is a code that cancels the
/// request's records. A code that keeps them brings the refused write back at
/// the next restart. `RetryableRefusal` is not final: a replicated entry is
/// delivered again. `RollbackFailed` says the state is unknown, so it stays.
pub(in crate::data::executor) fn refusal_after_undo(code: ErrorCode) -> ErrorCode {
    if write_definitely_not_applied(&code) || matches!(code, ErrorCode::RollbackFailed { .. }) {
        return code;
    }
    ErrorCode::RetryableRefusal {
        reason: format!("the write failed and every change of it was put back: {code:?}"),
    }
}

#[cfg(test)]
#[path = "partial_refusal_tests.rs"]
mod tests;
