// SPDX-License-Identifier: BUSL-1.1

//! The one place a Data-Plane error `Response` becomes a typed `Err`.
//!
//! Every Control-Plane seam that collapses a shard `Response` into a
//! `crate::Result` goes through here, so an error status can never flatten
//! into an empty success payload.

use crate::bridge::envelope::{ErrorCode, Response, Status};

/// Whether the core refused the task with `ErrorCode::NotFound`: a read
/// that found no row. [`reject_data_plane_error`] passes it as an empty
/// success, and the flag keeps the verdict for a caller that needs it.
pub(crate) fn is_not_found(resp: &Response) -> bool {
    resp.status == Status::Error && resp.error_code.as_deref() == Some(&ErrorCode::NotFound)
}

/// Reject a Data-Plane error response, keeping its typed code.
///
/// `NotFound` passes: it means the shard holds no slice of the collection,
/// which reads back as an empty — still validatable — observation. Every
/// other code crosses as `Error::DataPlane` so its SQLSTATE survives. An
/// error status carrying no code fails closed rather than reading as success.
///
/// `DeadlineExceeded` and `ExpiredBeforeExecution` are the exception, and
/// they cross as [`crate::Error::DeadlineExceeded`]. A shard refusing an
/// expired task is the
/// statement running out of time — the same condition the Control-Plane timer
/// reports — so both produce one variant and one SQLSTATE. Leaving it wrapped
/// would make the SQLSTATE a client sees depend on which half of that race
/// won.
pub(crate) fn reject_data_plane_error(resp: &Response) -> crate::Result<()> {
    if resp.status != Status::Error {
        return Ok(());
    }
    match resp.error_code.as_deref() {
        Some(ErrorCode::NotFound) => Ok(()),
        Some(ErrorCode::DeadlineExceeded | ErrorCode::ExpiredBeforeExecution) => {
            Err(crate::Error::DeadlineExceeded {
                request_id: resp.request_id,
            })
        }
        Some(code) => Err(crate::Error::DataPlane(code.clone())),
        None => Err(crate::Error::DataPlane(ErrorCode::Internal {
            detail: "data plane returned an error status with no error code".into(),
        })),
    }
}

#[cfg(test)]
#[path = "error_status_tests.rs"]
mod tests;
