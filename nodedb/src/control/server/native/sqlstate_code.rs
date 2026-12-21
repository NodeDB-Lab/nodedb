// SPDX-License-Identifier: BUSL-1.1

//! Native error frames authored as a bare SQLSTATE.
//!
//! A native error frame carries both a SQLSTATE and the stable numeric NodeDB
//! code, and the client rebuilds its typed error from the number: a frame that
//! ships `ndb_code == 0` collapses on arrival into a generic internal failure,
//! so `is_not_found()`, `is_auth_denied()` and `is_retriable()` all answer
//! wrongly for it.
//!
//! Most frames get their number from [`crate::error_classify::classify`],
//! which is the one internal-`Error`-to-public mapping the crate owns. This
//! module serves the frames that never held an `Error` to classify: the
//! session and dispatch guards that reject a request with a literal SQLSTATE
//! and a static message. For those the SQLSTATE *is* the only classification
//! the server produced, so the number comes from the one SQLSTATE-to-code
//! table, [`code_for_sqlstate`], which DDL refusals read too. A bare `0A000`
//! therefore carries the same feature-not-supported class on native as on
//! pgwire.
//!
//! A SQLSTATE that more than one code shares (`0A000`, `55006`, `57014`,
//! `28000`, `XX000`, `02000` in their special meanings) has a typed constant
//! a `&str` parameter rejects, so a site that means one of those special
//! codes builds its frame from the code, not from this table.

use nodedb_types::protocol::NativeResponse;

use crate::control::server::shared::ddl::result::code_for_sqlstate;

/// Build a native error frame from a bare SQLSTATE, classifying it through
/// [`code_for_sqlstate`].
///
/// Use this wherever a site rejects a request with a literal SQLSTATE and no
/// `Error` value. A site that holds an `Error` must use
/// `error_to_native` / `error_to_native_with_sqlstate` instead: those read the
/// classification the error already carries rather than inferring one.
pub(crate) fn sqlstate_error(
    seq: u64,
    sqlstate_str: impl Into<String>,
    message: impl Into<String>,
) -> NativeResponse {
    let sqlstate_str = sqlstate_str.into();
    let ndb_code = code_for_sqlstate(&sqlstate_str).0;
    NativeResponse::error_with_code(seq, sqlstate_str, message, ndb_code)
}

#[cfg(test)]
#[path = "sqlstate_code_tests.rs"]
mod tests;
