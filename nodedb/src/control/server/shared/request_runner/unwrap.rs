// SPDX-License-Identifier: BUSL-1.1

//! Stateless `BEGIN ... COMMIT`/`ROLLBACK` transaction wrapper detection and
//! unwrapping for multi-statement requests.

use nodedb_sql::txn_control::{AccessMode, TxnControl, classify as classify_txn_control};
use nodedb_types::error::sqlstate;

use crate::control::server::shared::ddl::DdlError;
use crate::control::server::shared::sql_split::Statement;
use crate::control::server::shared::statement_exec::StatementAt;

use super::error::{RunnerCause, RunnerError};

/// How an unwrapped stateless transaction batch ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WrapperEnd {
    Commit,
    Rollback,
}

/// One statement surviving wrapper removal, retaining its 0-based index in
/// the original request for accurate `StatementAt` reporting.
#[derive(Debug, Clone, Copy)]
pub(crate) struct IndexedStatement<'a> {
    pub(crate) index: usize,
    pub(crate) statement: &'a Statement,
}

/// Result of inspecting a multi-statement request for a stateless `BEGIN ...`
/// `COMMIT`/`ROLLBACK` wrapper.
#[derive(Debug)]
pub(crate) struct StatelessWrapper<'a> {
    pub(crate) access_mode: Option<AccessMode>,
    pub(crate) wrapper_end: Option<WrapperEnd>,
    pub(crate) statements: Vec<IndexedStatement<'a>>,
}

/// Inspect `statements` BEFORE any statement runs, unwrapping a valid outer
/// `BEGIN`/`START TRANSACTION` ... `COMMIT`/`ROLLBACK` wrapper when
/// `allow_wrapper` is true, and rejecting stray/nested/disabled transaction
/// control with SQLSTATE `0A000`.
pub(crate) fn unwrap_stateless_txn<'a>(
    full_sql: &str,
    statements: &'a [Statement],
    allow_wrapper: bool,
) -> Result<StatelessWrapper<'a>, RunnerError> {
    let total = statements.len();
    if total == 0 {
        return Ok(StatelessWrapper {
            access_mode: None,
            wrapper_end: None,
            statements: Vec::new(),
        });
    }

    let first_ctrl = classify_txn_control(&statements[0].text);
    if let Some(TxnControl::Begin(modes)) = first_ctrl {
        let last_idx = total - 1;
        let wrapper_end = if total >= 2 {
            match classify_txn_control(&statements[last_idx].text) {
                Some(TxnControl::Commit) => WrapperEnd::Commit,
                Some(TxnControl::Rollback) => WrapperEnd::Rollback,
                _ => {
                    return Err(unsupported(
                        StatementAt::of(0, total),
                        full_sql,
                        "BEGIN in a stateless request must be closed with COMMIT or ROLLBACK",
                    ));
                }
            }
        } else {
            return Err(unsupported(
                StatementAt::of(0, total),
                full_sql,
                "BEGIN in a stateless request must be closed with COMMIT or ROLLBACK",
            ));
        };

        if !allow_wrapper {
            return Err(unsupported(
                StatementAt::of(0, total),
                full_sql,
                "stateless BEGIN ... COMMIT/ROLLBACK wrapper is disabled by server configuration",
            ));
        }

        if let Some(refusal) = modes.refusal("BEGIN") {
            return Err(unsupported(StatementAt::of(0, total), full_sql, &refusal));
        }

        let mut inner = Vec::with_capacity(total.saturating_sub(2));
        for (index, statement) in statements.iter().enumerate().take(last_idx).skip(1) {
            if classify_txn_control(&statement.text).is_some() {
                return Err(unsupported(
                    StatementAt::of(index, total),
                    full_sql,
                    "nested or mid-request transaction control is not allowed in stateless requests",
                ));
            }
            inner.push(IndexedStatement { index, statement });
        }

        return Ok(StatelessWrapper {
            access_mode: modes.access,
            wrapper_end: Some(wrapper_end),
            statements: inner,
        });
    }

    let mut indexed = Vec::with_capacity(total);
    for (index, statement) in statements.iter().enumerate() {
        if classify_txn_control(&statement.text).is_some() {
            return Err(unsupported(
                StatementAt::of(index, total),
                full_sql,
                "transaction control statement requires a BEGIN ... COMMIT/ROLLBACK wrapper covering the whole stateless request",
            ));
        }
        indexed.push(IndexedStatement { index, statement });
    }

    Ok(StatelessWrapper {
        access_mode: None,
        wrapper_end: None,
        statements: indexed,
    })
}

fn unsupported(at: Option<StatementAt>, full_sql: &str, message: &str) -> RunnerError {
    RunnerError::admission(
        at,
        full_sql,
        RunnerCause::Ddl(DdlError::new(sqlstate::FEATURE_NOT_SUPPORTED, message)),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::shared::sql_split::split_statements;

    fn unwrap(sql: &str, allow: bool) -> Result<StatelessWrapper<'static>, RunnerError> {
        let leaked: &'static str = Box::leak(sql.to_owned().into_boxed_str());
        let stmts: &'static [Statement] = Box::leak(split_statements(leaked).into_boxed_slice());
        unwrap_stateless_txn(leaked, stmts, allow)
    }

    #[test]
    fn unwraps_begin_commit_and_rollback() {
        let w = unwrap(
            "BEGIN; CREATE COLLECTION c; INSERT INTO c VALUES (1); COMMIT",
            true,
        )
        .expect("valid BEGIN..COMMIT");
        assert_eq!(w.wrapper_end, Some(WrapperEnd::Commit));
        assert_eq!(w.statements.len(), 2);
        assert_eq!(w.statements[0].index, 1);
        assert_eq!(w.statements[1].index, 2);

        let rb = unwrap("START TRANSACTION READ ONLY; SELECT 1; ROLLBACK", true)
            .expect("valid START TRANSACTION..ROLLBACK");
        assert_eq!(rb.wrapper_end, Some(WrapperEnd::Rollback));
        assert_eq!(rb.access_mode, Some(AccessMode::ReadOnly));
        assert_eq!(rb.statements.len(), 1);
        assert_eq!(rb.statements[0].index, 1);
    }

    #[test]
    fn refuses_when_policy_disables_stateless_wrapper() {
        let err = unwrap("BEGIN; SELECT 1; COMMIT", false).expect_err("disabled must refuse");
        assert_eq!(err.phase, super::super::error::ErrorPhase::Admission);
        let RunnerCause::Ddl(ddl) = err.into_parts().cause else {
            panic!("expected DdlError");
        };
        assert_eq!(ddl.sqlstate, "0A000");
    }

    #[test]
    fn refuses_unclosed_nested_and_stray_txn_control() {
        for bad in [
            "BEGIN; INSERT INTO t VALUES (1)",
            "BEGIN; SAVEPOINT s1; INSERT INTO t VALUES (1); COMMIT",
            "BEGIN; BEGIN; SELECT 1; COMMIT",
            "INSERT INTO t VALUES (1); COMMIT",
            "INSERT INTO t VALUES (1); BEGIN; SELECT 1; COMMIT",
            "START TRANSACTION DEFERRABLE; SELECT 1; COMMIT",
        ] {
            let err = unwrap(bad, true).unwrap_err();
            let RunnerCause::Ddl(ddl) = err.into_parts().cause else {
                panic!("expected DdlError for {bad}");
            };
            assert_eq!(ddl.sqlstate, "0A000", "{bad}");
        }
    }
}
