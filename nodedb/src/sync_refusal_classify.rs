// SPDX-License-Identifier: BUSL-1.1

//! Deterministic Data-Plane [`ErrorCode`] to [`ViolationType`] classification.
//!
//! Only errors whose outcome proves the write never applied and every resend
//! fails identically classify as `Some(ViolationType)`. Transient, storage,
//! budget, concurrency, leader, deadline, and post-mutation faults return
//! `None`, leaving the producer sequence unconsumed.

use nodedb_types::sync::violation::ViolationType;

use crate::bridge::envelope::ErrorCode;

/// Map deterministic pre-mutation Data-Plane [`ErrorCode`]s to a terminal
/// [`ViolationType`], returning `None` for non-terminal errors.
pub(crate) fn classify_sync_refusal(code: &ErrorCode, field: &str) -> Option<ViolationType> {
    match code {
        ErrorCode::RejectedAuthz { resource } => Some(ViolationType::RlsPolicyViolation {
            policy_name: resource.clone(),
        }),
        ErrorCode::RejectedConstraint { constraint, detail } => {
            Some(classify_constraint(constraint, detail, field))
        }
        ErrorCode::RejectedDanglingEdge { missing_node } => {
            Some(ViolationType::ForeignKeyMissing {
                referenced_id: missing_node.clone(),
            })
        }
        ErrorCode::AppendOnlyViolation { collection } => Some(ViolationType::ConstraintViolation {
            detail: format!("append-only violation on '{collection}'"),
        }),
        ErrorCode::PeriodLocked { collection } => Some(ViolationType::ConstraintViolation {
            detail: format!("period locked on '{collection}'"),
        }),
        ErrorCode::BalanceViolation { detail, .. }
        | ErrorCode::StateTransitionViolation { detail, .. }
        | ErrorCode::TransitionCheckViolation { detail, .. }
        | ErrorCode::ProgramLimitExceeded { detail }
        | ErrorCode::ExecutionLimitExceeded { detail } => {
            Some(ViolationType::ConstraintViolation {
                detail: detail.clone(),
            })
        }
        ErrorCode::RejectedPrevalidation { reason } => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: reason.clone(),
        }),
        ErrorCode::BadRequest { detail }
        | ErrorCode::InvalidTextRepresentation { detail }
        | ErrorCode::DatatypeMismatch { detail }
        | ErrorCode::InvalidDatetimeFormat { detail }
        | ErrorCode::DatetimeFieldOverflow { detail }
        | ErrorCode::NumericValueOutOfRange { detail }
        | ErrorCode::DataException { detail }
        | ErrorCode::Unsupported { detail }
        | ErrorCode::InvalidArgumentForLogarithm { detail }
        | ErrorCode::InvalidArgumentForPowerFunction { detail }
        | ErrorCode::CardinalityViolation { detail } => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: detail.clone(),
        }),
        ErrorCode::TypeGuardViolation { detail, .. } | ErrorCode::TypeMismatch { detail, .. } => {
            Some(ViolationType::SchemaViolation {
                field: field.to_owned(),
                reason: detail.clone(),
            })
        }
        ErrorCode::UndefinedColumn { column } => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: format!("column \"{column}\" does not exist"),
        }),
        ErrorCode::TextColumn {
            collection,
            column,
            fault,
        } => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: fault.describe(collection, column),
        }),
        ErrorCode::DivisionByZero => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: "division by zero".to_owned(),
        }),
        ErrorCode::UndefinedFunction { name } => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: format!("function {name}(...) does not exist"),
        }),
        ErrorCode::NodeLabelLimit { node, label, limit } => Some(ViolationType::SchemaViolation {
            field: field.to_owned(),
            reason: crate::error_from_data_plane::node_label_limit_message(node, label, *limit),
        }),
        ErrorCode::ResourcesExhausted
        | ErrorCode::Backpressure { .. }
        | ErrorCode::RateExceeded { .. }
        | ErrorCode::DispatchCapacity { .. }
        | ErrorCode::CollectionDraining { .. }
        | ErrorCode::Internal { .. }
        | ErrorCode::RetryableRefusal { .. }
        | ErrorCode::OllpRetryRequired
        | ErrorCode::ConflictRetry
        | ErrorCode::SerializationConflict { .. }
        | ErrorCode::StalePinnedSchema { .. }
        | ErrorCode::TransactionRollback { .. }
        | ErrorCode::CoreFailStopped { .. }
        | ErrorCode::DeadlineExceeded
        | ErrorCode::QueryCancelled
        | ErrorCode::ExpiredBeforeExecution
        | ErrorCode::RollbackFailed { .. }
        | ErrorCode::SyncRejected { .. }
        | ErrorCode::SyncNotApplied { .. }
        | ErrorCode::NotFound
        | ErrorCode::VectorIndexNotFound { .. }
        | ErrorCode::CrdtFrontierMismatch { .. }
        | ErrorCode::DuplicateWrite
        | ErrorCode::PeriodLockMisconfigured { .. }
        | ErrorCode::RetentionViolation { .. }
        | ErrorCode::LegalHoldActive { .. }
        | ErrorCode::CounterFault { .. }
        | ErrorCode::InsufficientBalance { .. }
        | ErrorCode::RecursionDepthExceeded { .. }
        | ErrorCode::ActiveSqlTransaction { .. }
        | ErrorCode::DependentObjectsExist { .. }
        | ErrorCode::UndefinedObject { .. }
        | ErrorCode::ObjectNotInPrerequisiteState { .. } => None,
    }
}

pub(crate) fn classify_constraint(constraint: &str, detail: &str, field: &str) -> ViolationType {
    match constraint {
        "unique" => ViolationType::UniqueViolation {
            field: field.to_owned(),
            value: detail.to_owned(),
        },
        "not_null" => ViolationType::NotNullViolation {
            field: detail.to_owned(),
        },
        "foreign_key" | "fk_missing" => ViolationType::ForeignKeyMissing {
            referenced_id: detail.to_owned(),
        },
        _ => ViolationType::ConstraintViolation {
            detail: detail.to_owned(),
        },
    }
}

#[cfg(test)]
#[path = "sync_refusal_classify_tests.rs"]
mod tests;
