// SPDX-License-Identifier: BUSL-1.1

//! NodeDB `Error` and Data Plane `ErrorCode` to PostgreSQL SQLSTATE mapping.

use nodedb_types::error::sqlstate;
use pgwire::error::{ErrorInfo, PgWireError};

use super::sqlstate_table::sqlstate_of;
use crate::control::server::response_shape::types::DmlFoldError;

pub(crate) use super::numeric_sqlstate::numeric_code_to_sqlstate;

/// Create a pgwire ErrorResponse with a SQLSTATE code.
pub fn sqlstate_error(code: &str, message: &str) -> PgWireError {
    PgWireError::UserError(Box::new(ErrorInfo::new(
        "ERROR".to_owned(),
        code.to_owned(),
        message.to_owned(),
    )))
}

/// Map a statement-tag fold refusal to the pgwire error the client reads.
/// Two tasks of one statement disagreeing on their verb is a planner bug,
/// so it surfaces as an internal error.
pub fn dml_fold_error_to_pg(e: &DmlFoldError) -> PgWireError {
    sqlstate_error(sqlstate::INTERNAL_ERROR, &e.to_string())
}

/// Map a NodeDB `Error` to the pgwire error the client reads, through the
/// one SQLSTATE table [`error_to_sqlstate`] owns.
pub fn error_to_pg(err: &crate::Error) -> PgWireError {
    let (severity, code, message) = error_to_sqlstate(err);
    super::error_detail::pg_error(severity, code, message, err)
}

/// Map a NodeDB `Error` to the pgwire error the client reads, with `context`
/// before its message. The SQLSTATE stays the error's own.
pub fn error_to_pg_in_context(context: &str, err: &crate::Error) -> PgWireError {
    let (severity, code, message) = error_to_sqlstate(err);
    super::error_detail::pg_error(severity, code, format!("{context}: {message}"), err)
}

/// Map an error raised while shaping a response to the pgwire error the
/// client reads, with the SQLSTATE its numeric code maps to. A per-row
/// sequence accessor refusal (`42704`, `55000`) or a division by zero
/// (`22012`) keeps its class instead of collapsing to `XX000`.
pub fn shape_error_to_pg(e: &nodedb_types::NodeDbError) -> PgWireError {
    sqlstate_error(numeric_code_to_sqlstate(e.code()), e.message())
}

/// Map a NodeDB `Error` to a PostgreSQL SQLSTATE code + message. A computed
/// entry's internal row key in the message shows as its alias.
pub fn error_to_sqlstate(err: &crate::Error) -> (&'static str, &'static str, String) {
    let (severity, code, message) = sqlstate_of(err);
    (
        severity,
        code,
        crate::control::planner::computed_row_key::decode_text(&message),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A typed error behind a context prefix keeps its own SQLSTATE.
    #[test]
    fn an_error_in_context_keeps_its_sqlstate() {
        let missing = crate::Error::CollectionNotFound {
            tenant_id: crate::types::TenantId::new(1),
            collection: "orders".into(),
        };
        match error_to_pg_in_context("catalog read", &missing) {
            PgWireError::UserError(info) => {
                assert_eq!(info.code, sqlstate::UNDEFINED_TABLE);
                assert!(
                    info.message.starts_with("catalog read: "),
                    "{}",
                    info.message
                );
            }
            other => panic!("expected a user error, got {other:?}"),
        }
    }
}
