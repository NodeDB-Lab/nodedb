// SPDX-License-Identifier: Apache-2.0

//! Write-path error constructors (codes 1000–1099 + accounting + type enforcement).

use std::fmt;

use super::super::code::ErrorCode;
use super::super::details::ErrorDetails;
use super::super::types::NodeDbError;

impl NodeDbError {
    /// `constraint` names the constraint kind (`"not_null"`, `"unique"`,
    /// ...) so every hop — local or reconstructed from a remote node — can
    /// pick the right SQLSTATE instead of guessing unique_violation for
    /// everything.
    pub fn constraint_violation(
        collection: impl Into<String>,
        constraint: impl Into<String>,
        detail: impl fmt::Display,
    ) -> Self {
        let collection = collection.into();
        let constraint = constraint.into();
        Self {
            code: ErrorCode::CONSTRAINT_VIOLATION,
            message: format!("constraint violation on {collection} ({constraint}): {detail}"),
            details: ErrorDetails::ConstraintViolation {
                collection,
                constraint,
            },
            cause: None,
        }
    }

    pub fn write_conflict(collection: impl Into<String>, document_id: impl Into<String>) -> Self {
        let collection = collection.into();
        let document_id = document_id.into();
        Self {
            code: ErrorCode::WRITE_CONFLICT,
            message: format!(
                "write conflict on {collection}/{document_id}, retry with idempotency key"
            ),
            details: ErrorDetails::WriteConflict {
                collection,
                document_id,
            },
            cause: None,
        }
    }

    pub fn deadline_exceeded() -> Self {
        Self {
            code: ErrorCode::DEADLINE_EXCEEDED,
            message: "request exceeded deadline".into(),
            details: ErrorDetails::DeadlineExceeded,
            cause: None,
        }
    }

    pub fn prevalidation_rejected(
        constraint: impl Into<String>,
        reason: impl fmt::Display,
    ) -> Self {
        let constraint = constraint.into();
        Self {
            code: ErrorCode::PREVALIDATION_REJECTED,
            message: format!("pre-validation rejected: {constraint} — {reason}"),
            details: ErrorDetails::PrevalidationRejected { constraint },
            cause: None,
        }
    }

    pub fn append_only_violation(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::APPEND_ONLY_VIOLATION,
            message: format!("append-only violation on {collection}: {detail}"),
            details: ErrorDetails::AppendOnlyViolation { collection },
            cause: None,
        }
    }

    pub fn balance_violation(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::BALANCE_VIOLATION,
            message: format!("balance violation on {collection}: {detail}"),
            details: ErrorDetails::BalanceViolation { collection },
            cause: None,
        }
    }

    pub fn period_locked(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::PERIOD_LOCKED,
            message: format!("period locked on {collection}: {detail}"),
            details: ErrorDetails::PeriodLocked { collection },
            cause: None,
        }
    }

    /// A period-lock reference row exists but does not carry the configured
    /// `status_column` — a misconfigured column name, refused as a config
    /// error rather than admitted or treated as locked. `row_identity`
    /// names the reference row that is missing the column.
    pub fn period_lock_misconfigured(
        collection: impl Into<String>,
        ref_table: impl Into<String>,
        status_column: impl Into<String>,
        row_identity: impl fmt::Display,
    ) -> Self {
        let collection = collection.into();
        let ref_table = ref_table.into();
        let status_column = status_column.into();
        Self {
            code: ErrorCode::PERIOD_LOCK_MISCONFIGURED,
            message: format!(
                "period lock on {collection} misconfigured: reference table \
                 '{ref_table}' row '{row_identity}' has no column '{status_column}'"
            ),
            details: ErrorDetails::PeriodLockMisconfigured {
                collection,
                ref_table,
                status_column,
            },
            cause: None,
        }
    }

    pub fn state_transition_violation(
        collection: impl Into<String>,
        detail: impl fmt::Display,
    ) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::STATE_TRANSITION_VIOLATION,
            message: format!("state transition violation on {collection}: {detail}"),
            details: ErrorDetails::StateTransitionViolation { collection },
            cause: None,
        }
    }

    pub fn transition_check_violation(
        collection: impl Into<String>,
        detail: impl fmt::Display,
    ) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::TRANSITION_CHECK_VIOLATION,
            message: format!("transition check violation on {collection}: {detail}"),
            details: ErrorDetails::TransitionCheckViolation { collection },
            cause: None,
        }
    }

    pub fn type_guard_violation(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::TYPE_GUARD_VIOLATION,
            message: format!("type guard violation on {collection}: {detail}"),
            details: ErrorDetails::TypeGuardViolation { collection },
            cause: None,
        }
    }

    pub fn retention_violation(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::RETENTION_VIOLATION,
            message: format!("retention violation on {collection}: {detail}"),
            details: ErrorDetails::RetentionViolation { collection },
            cause: None,
        }
    }

    pub fn legal_hold_active(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::LEGAL_HOLD_ACTIVE,
            message: format!("legal hold active on {collection}: {detail}"),
            details: ErrorDetails::LegalHoldActive { collection },
            cause: None,
        }
    }

    pub fn type_mismatch(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::TYPE_MISMATCH,
            message: format!("type mismatch on {collection}: {detail}"),
            details: ErrorDetails::TypeMismatch { collection },
            cause: None,
        }
    }

    pub fn overflow(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::OVERFLOW,
            message: format!("arithmetic overflow on {collection}: {detail}"),
            details: ErrorDetails::Overflow { collection },
            cause: None,
        }
    }

    /// A KV counter atomic (`INCR`, `INCRBYFLOAT`) refused on `collection`.
    ///
    /// `fault` is the client text, e.g. `value is not an integer or out of
    /// range`. The message is `"{fault} on {collection}"`, the text the SQL
    /// surfaces send. `out_of_range` picks the class, and both classes are
    /// the data-exception class (`22`) the SQL surfaces send:
    ///
    /// - `OVERFLOW` for a result out of range (SQLSTATE `22003`).
    /// - `INVALID_TEXT_REPRESENTATION` for a stored value that does not parse
    ///   (SQLSTATE `22P02`). `TYPE_MISMATCH` is the class for a key that holds
    ///   the wrong kind of value (SQLSTATE `42846`), a different condition.
    pub fn kv_counter_fault(
        collection: impl Into<String>,
        fault: impl fmt::Display,
        out_of_range: bool,
    ) -> Self {
        let collection = collection.into();
        let message = format!("{fault} on {collection}");
        if out_of_range {
            Self {
                code: ErrorCode::OVERFLOW,
                message,
                details: ErrorDetails::Overflow { collection },
                cause: None,
            }
        } else {
            Self::invalid_text_representation(message)
        }
    }

    pub fn insufficient_balance(collection: impl Into<String>, detail: impl fmt::Display) -> Self {
        let collection = collection.into();
        Self {
            code: ErrorCode::INSUFFICIENT_BALANCE,
            message: format!("insufficient balance on {collection}: {detail}"),
            details: ErrorDetails::InsufficientBalance { collection },
            cause: None,
        }
    }

    pub fn rate_exceeded(gate: impl Into<String>, detail: impl fmt::Display) -> Self {
        let gate = gate.into();
        Self {
            code: ErrorCode::RATE_EXCEEDED,
            message: format!("rate limit exceeded for {gate}: {detail}"),
            details: ErrorDetails::RateExceeded { gate },
            cause: None,
        }
    }

    /// A transaction rolled back for a reason other than a serialization
    /// conflict. SQLSTATE `40000` (`transaction_rollback`). The client
    /// retries it. `detail` is the full message.
    pub fn transaction_rollback(detail: impl Into<String>) -> Self {
        let detail = detail.into();
        Self {
            code: ErrorCode::TRANSACTION_ROLLBACK,
            message: detail.clone(),
            details: ErrorDetails::TransactionRollback { detail },
            cause: None,
        }
    }

    /// The statement cannot run inside an explicit transaction block.
    /// SQLSTATE `25001` (`active_sql_transaction`). `detail` is the full
    /// message.
    pub fn active_sql_transaction(detail: impl Into<String>) -> Self {
        let detail = detail.into();
        Self {
            code: ErrorCode::ACTIVE_SQL_TRANSACTION,
            message: detail.clone(),
            details: ErrorDetails::ActiveSqlTransaction { detail },
            cause: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_counter_fault_uses_invalid_text_representation_on_parse_fault() {
        let parse_err = NodeDbError::kv_counter_fault(
            "counters",
            "value is not an integer or out of range",
            false,
        );
        assert_eq!(parse_err.code(), ErrorCode::INVALID_TEXT_REPRESENTATION);
        assert_eq!(
            parse_err.message(),
            "value is not an integer or out of range on counters"
        );
        assert_eq!(
            parse_err.details(),
            &ErrorDetails::InvalidTextRepresentation {
                detail: "value is not an integer or out of range on counters".into(),
            }
        );

        let overflow_err = NodeDbError::kv_counter_fault(
            "counters",
            "increment or decrement would overflow",
            true,
        );
        assert_eq!(overflow_err.code(), ErrorCode::OVERFLOW);
        assert_eq!(
            overflow_err.details(),
            &ErrorDetails::Overflow {
                collection: "counters".into(),
            }
        );
    }
}
