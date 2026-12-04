// SPDX-License-Identifier: Apache-2.0

//! Transaction-state error constructors (codes 1032–1035): an aborted
//! block, a missing block, an unknown savepoint, and a misplaced
//! transaction-control statement.

use super::super::code::ErrorCode;
use super::super::details::ErrorDetails;
use super::super::types::NodeDbError;

/// The PostgreSQL message for a statement refused in an aborted block.
const TRANSACTION_ABORTED_MESSAGE: &str =
    "current transaction is aborted, commands ignored until end of transaction block";

impl NodeDbError {
    /// The transaction block is aborted. SQLSTATE `25P02`
    /// (`in_failed_sql_transaction`). Only ROLLBACK or ROLLBACK TO
    /// SAVEPOINT run until the block ends.
    pub fn transaction_aborted() -> Self {
        Self {
            code: ErrorCode::IN_FAILED_SQL_TRANSACTION,
            message: TRANSACTION_ABORTED_MESSAGE.to_owned(),
            details: ErrorDetails::InFailedSqlTransaction,
            cause: None,
        }
    }

    /// `statement` needs a transaction block, and none is open. SQLSTATE
    /// `25P01` (`no_active_sql_transaction`). `statement` is the command
    /// name, such as `SAVEPOINT` or `RELEASE SAVEPOINT`.
    pub fn no_active_transaction(statement: &str) -> Self {
        Self {
            code: ErrorCode::NO_ACTIVE_SQL_TRANSACTION,
            message: format!("{statement} can only be used in transaction blocks"),
            details: ErrorDetails::NoActiveSqlTransaction,
            cause: None,
        }
    }

    /// The savepoint `name` does not exist in the transaction block.
    /// SQLSTATE `3B001` (`invalid_savepoint_specification`).
    pub fn unknown_savepoint(name: impl Into<String>) -> Self {
        let savepoint = name.into();
        Self {
            code: ErrorCode::INVALID_SAVEPOINT_SPECIFICATION,
            message: format!("savepoint \"{savepoint}\" does not exist"),
            details: ErrorDetails::InvalidSavepointSpecification { savepoint },
            cause: None,
        }
    }

    /// A transaction-control statement ran where the block state refuses
    /// it. SQLSTATE `25000` (`invalid_transaction_state`). `detail` is the
    /// full message.
    pub fn invalid_transaction_state(detail: impl Into<String>) -> Self {
        let detail = detail.into();
        Self {
            code: ErrorCode::INVALID_TRANSACTION_STATE,
            message: detail.clone(),
            details: ErrorDetails::InvalidTransactionState { detail },
            cause: None,
        }
    }

    /// A write ran inside a read-only transaction. SQLSTATE `25006`
    /// (`read_only_sql_transaction`).
    pub fn read_only_transaction(statement: &str) -> Self {
        let detail = format!("cannot execute {statement} in a read-only transaction");
        Self {
            code: ErrorCode::READ_ONLY_SQL_TRANSACTION,
            message: detail.clone(),
            details: ErrorDetails::ReadOnlySqlTransaction { detail },
            cause: None,
        }
    }
}
