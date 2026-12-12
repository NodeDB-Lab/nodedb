// SPDX-License-Identifier: BUSL-1.1

//! The pgwire error frame of a NodeDB `Error`, with its DETAIL line.

use pgwire::error::{ErrorInfo, PgWireError};

/// The pgwire error with `severity`, `code` and `message`, and the DETAIL
/// line `err` carries, when it carries one.
pub(super) fn pg_error(
    severity: &str,
    code: &str,
    message: String,
    err: &crate::Error,
) -> PgWireError {
    let mut info = ErrorInfo::new(severity.to_owned(), code.to_owned(), message);
    info.detail = err.detail_line().map(str::to_string);
    info.hint = err.hint_line();
    PgWireError::UserError(Box::new(info))
}
