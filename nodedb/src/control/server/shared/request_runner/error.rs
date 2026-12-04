// SPDX-License-Identifier: BUSL-1.1

//! Structured errors carried out of the unified sequential runner so every
//! transport renders its native status/SQLSTATE/code/details alongside
//! [`StatementAt`] position context.

use crate::control::server::shared::ddl::DdlError;
use crate::control::server::shared::statement_exec::{StatementAt, StatementError};
use crate::types::TenantId;

/// Stage where a multi-statement request failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ErrorPhase {
    /// Failed before Data-Plane execution/commit: wrapper validation,
    /// CHECK/enum enforcement, syntax/planning, authorization, quota,
    /// lease admission, or DDL dispatch.
    Admission,
    /// Failed during Data-Plane task staging/dispatch, response shaping,
    /// transaction commit, or mirror sync confirmation.
    Execution,
}

/// Underlying protocol-neutral error from a statement or transaction step.
#[derive(Debug)]
pub(crate) enum RunnerCause {
    Engine(crate::Error),
    Ddl(DdlError),
    Statement(StatementError),
}

/// Payloads of [`RunnerError`], heap-allocated so `Result<_, RunnerError>`
/// stays pointer-sized on success paths.
#[derive(Debug)]
pub(crate) struct RunnerErrorInner {
    pub(crate) phase: ErrorPhase,
    pub(crate) at: Option<StatementAt>,
    pub(crate) sql: String,
    pub(crate) cause: RunnerCause,
}

/// Error returned by the unified multi-statement runner, carrying the
/// failing statement index/offset when known.
#[derive(Debug)]
pub(crate) struct RunnerError(Box<RunnerErrorInner>);

impl std::ops::Deref for RunnerError {
    type Target = RunnerErrorInner;

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl RunnerError {
    pub(crate) fn admission(at: Option<StatementAt>, sql: &str, cause: RunnerCause) -> Self {
        Self(Box::new(RunnerErrorInner {
            phase: ErrorPhase::Admission,
            at,
            sql: sql.to_owned(),
            cause,
        }))
    }

    pub(crate) fn execution(at: Option<StatementAt>, sql: &str, cause: RunnerCause) -> Self {
        Self(Box::new(RunnerErrorInner {
            phase: ErrorPhase::Execution,
            at,
            sql: sql.to_owned(),
            cause,
        }))
    }

    /// Unwrap the heap-allocated error payload by value.
    pub(crate) fn into_parts(self) -> RunnerErrorInner {
        *self.0
    }

    /// Collapse into a `crate::Error` when a caller only carries `crate::Error`.
    pub(crate) fn into_crate_error(self, tenant_id: TenantId) -> crate::Error {
        match self.0.cause {
            RunnerCause::Engine(err) => err,
            RunnerCause::Ddl(err) => crate::Error::from(err),
            RunnerCause::Statement(err) => err.into_error(tenant_id),
        }
    }

    /// Map this error to `(sqlstate, formatted_message, ndb_code)` preserving
    /// statement number/position prefix when present.
    pub(crate) fn format_gateway_message(&self, tenant_id: TenantId) -> String {
        let base = match &self.cause {
            RunnerCause::Engine(err) => {
                let (_status, msg) = crate::control::gateway::GatewayErrorMap::to_http(err);
                crate::control::planner::computed_row_key::decode_text(&msg)
            }
            RunnerCause::Ddl(err) => err.message.clone(),
            RunnerCause::Statement(err) => {
                let owned = clone_statement_error_as_engine(err, tenant_id);
                let (_status, msg) = crate::control::gateway::GatewayErrorMap::to_http(&owned);
                crate::control::planner::computed_row_key::decode_text(&msg)
            }
        };
        format_statement_at(self.at, &self.sql, &base)
    }

    /// Numeric public error code when known.
    pub(crate) fn public_code(&self, tenant_id: TenantId) -> nodedb_types::error::ErrorCode {
        match &self.cause {
            RunnerCause::Engine(err) => crate::error_classify::classify(err).code(),
            RunnerCause::Ddl(err) => err.code,
            RunnerCause::Statement(err) => match err {
                StatementError::Shape(n) => n.code(),
                other => {
                    let owned = clone_statement_error_as_engine(other, tenant_id);
                    crate::error_classify::classify(&owned).code()
                }
            },
        }
    }
}

/// Convert a borrowed [`StatementError`] into an owned `crate::Error` without
/// consuming `RunnerError`.
pub(crate) fn clone_statement_error_as_engine(
    err: &StatementError,
    tenant_id: TenantId,
) -> crate::Error {
    match err {
        StatementError::Error(e) | StatementError::Quota(e) => crate::Error::Internal {
            detail: e.to_string(),
        },
        StatementError::TenantIsolation => crate::Error::RejectedAuthz {
            tenant_id,
            resource: "tenant isolation violation".into(),
        },
        StatementError::Rejected(Some(code)) => crate::Error::DataPlane(code.clone()),
        StatementError::Rejected(None) => crate::Error::Internal {
            detail: "unknown data plane error".into(),
        },
        StatementError::Response(resp) => match resp.error_code.as_deref() {
            Some(code) => crate::Error::DataPlane(code.clone()),
            None => crate::Error::Internal {
                detail: "data plane returned an error status with no error code".into(),
            },
        },
        StatementError::DmlFold(e) => crate::Error::Internal {
            detail: e.to_string(),
        },
        StatementError::Shape(e) => crate::Error::Shaping(Box::new(e.clone())),
    }
}

/// Prefix `message` with `"statement <k> of <n> (at char <pos>): "` when
/// `at` identifies a statement in a multi-statement request.
pub(crate) fn format_statement_at(
    at: Option<StatementAt>,
    full_sql: &str,
    message: &str,
) -> String {
    let Some(at) = at else {
        return message.to_owned();
    };
    let num = at.number();
    let total = at.statements;
    match at.position(full_sql) {
        Some(pos) => format!("statement {num} of {total} (at char {pos}): {message}"),
        None => format!("statement {num} of {total}: {message}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_statement_at_includes_number_and_position() {
        let sql = "SELECT 1; SELECT * FROM missing";
        let at = StatementAt::of(1, 2).expect("statement 2 of 2");
        let msg = format_statement_at(Some(at), sql, "collection 'missing' not found");
        assert_eq!(
            msg,
            "statement 2 of 2 (at char 11): collection 'missing' not found"
        );
    }

    #[test]
    fn format_statement_at_none_leaves_message_untouched() {
        assert_eq!(
            format_statement_at(None, "SELECT 1", "syntax error"),
            "syntax error"
        );
    }
}
