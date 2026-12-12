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
mod tests {
    use nodedb_types::sync::wire::SyncProvenance;
    use nodedb_types::text_search::TextColumnFault;

    use super::*;
    use crate::bridge::envelope::{CounterFault, SyncHold};

    fn prov() -> SyncProvenance {
        SyncProvenance {
            producer_id: 1,
            epoch: 1,
            stream_id: 2,
            seq: 3,
        }
    }

    #[test]
    fn deterministic_codes_map_to_expected_violations() {
        assert_eq!(
            classify_sync_refusal(
                &ErrorCode::RejectedAuthz {
                    resource: "own_rows".into(),
                },
                "orders",
            ),
            Some(ViolationType::RlsPolicyViolation {
                policy_name: "own_rows".into(),
            })
        );
        assert_eq!(
            classify_sync_refusal(
                &ErrorCode::RejectedConstraint {
                    constraint: "unique".into(),
                    detail: "dup".into(),
                },
                "orders",
            ),
            Some(ViolationType::UniqueViolation {
                field: "orders".into(),
                value: "dup".into(),
            })
        );
        assert_eq!(
            classify_sync_refusal(
                &ErrorCode::RejectedConstraint {
                    constraint: "not_null".into(),
                    detail: "name".into(),
                },
                "orders",
            ),
            Some(ViolationType::NotNullViolation {
                field: "name".into(),
            })
        );
        assert_eq!(
            classify_sync_refusal(
                &ErrorCode::RejectedConstraint {
                    constraint: "foreign_key".into(),
                    detail: "u1".into(),
                },
                "orders",
            ),
            Some(ViolationType::ForeignKeyMissing {
                referenced_id: "u1".into(),
            })
        );
        assert_eq!(
            classify_sync_refusal(
                &ErrorCode::RejectedConstraint {
                    constraint: "check".into(),
                    detail: "positive amount".into(),
                },
                "orders",
            ),
            Some(ViolationType::ConstraintViolation {
                detail: "positive amount".into(),
            })
        );
        assert_eq!(
            classify_sync_refusal(
                &ErrorCode::RejectedDanglingEdge {
                    missing_node: "n9".into(),
                },
                "edges",
            ),
            Some(ViolationType::ForeignKeyMissing {
                referenced_id: "n9".into(),
            })
        );

        let constraint_codes = [
            ErrorCode::AppendOnlyViolation {
                collection: "log".into(),
            },
            ErrorCode::BalanceViolation {
                collection: "ledger".into(),
                detail: "unbalanced".into(),
            },
            ErrorCode::PeriodLocked {
                collection: "ledger".into(),
            },
            ErrorCode::StateTransitionViolation {
                collection: "orders".into(),
                detail: "closed".into(),
            },
            ErrorCode::TransitionCheckViolation {
                collection: "orders".into(),
                detail: "predicate false".into(),
            },
            ErrorCode::ProgramLimitExceeded {
                detail: "row too large".into(),
            },
            ErrorCode::ExecutionLimitExceeded {
                detail: "limit hit".into(),
            },
        ];
        for code in constraint_codes {
            assert!(
                matches!(
                    classify_sync_refusal(&code, "orders"),
                    Some(ViolationType::ConstraintViolation { .. })
                ),
                "expected ConstraintViolation for {code:?}"
            );
        }

        let schema_codes = [
            ErrorCode::RejectedPrevalidation {
                reason: "bad".into(),
            },
            ErrorCode::BadRequest {
                detail: "bad".into(),
            },
            ErrorCode::InvalidTextRepresentation {
                detail: "bad int".into(),
            },
            ErrorCode::DatatypeMismatch {
                detail: "wrong type".into(),
            },
            ErrorCode::InvalidDatetimeFormat {
                detail: "bad date".into(),
            },
            ErrorCode::DatetimeFieldOverflow {
                detail: "date range".into(),
            },
            ErrorCode::NumericValueOutOfRange {
                detail: "smallint".into(),
            },
            ErrorCode::DataException {
                detail: "dim mismatch".into(),
            },
            ErrorCode::TypeGuardViolation {
                collection: "orders".into(),
                detail: "guard".into(),
            },
            ErrorCode::TypeMismatch {
                collection: "orders".into(),
                detail: "mismatch".into(),
            },
            ErrorCode::UndefinedColumn {
                column: "missing".into(),
            },
            ErrorCode::TextColumn {
                collection: "orders".into(),
                column: "body".into(),
                fault: TextColumnFault::Undeclared,
            },
            ErrorCode::Unsupported {
                detail: "no support".into(),
            },
            ErrorCode::DivisionByZero,
            ErrorCode::UndefinedFunction {
                name: "nope".into(),
            },
            ErrorCode::InvalidArgumentForLogarithm {
                detail: "neg".into(),
            },
            ErrorCode::InvalidArgumentForPowerFunction {
                detail: "neg".into(),
            },
            ErrorCode::CardinalityViolation {
                detail: "multi".into(),
            },
            ErrorCode::NodeLabelLimit {
                node: "n1".into(),
                label: "l1".into(),
                limit: 4,
            },
        ];
        for code in schema_codes {
            assert!(
                matches!(
                    classify_sync_refusal(&code, "orders"),
                    Some(ViolationType::SchemaViolation { ref field, .. }) if field == "orders"
                ),
                "expected SchemaViolation for {code:?}"
            );
        }
    }

    #[test]
    fn transient_storage_budget_and_gate_codes_stay_non_terminal() {
        let non_terminal = [
            ErrorCode::ResourcesExhausted,
            ErrorCode::Backpressure {
                engine: "document_strict".into(),
            },
            ErrorCode::RateExceeded {
                gate: "sync".into(),
                retry_after_ms: 100,
            },
            ErrorCode::DispatchCapacity {
                reason: "full".into(),
            },
            ErrorCode::CollectionDraining {
                collection: "orders".into(),
            },
            ErrorCode::Internal {
                detail: "io fault".into(),
            },
            ErrorCode::RetryableRefusal {
                reason: "rebalance".into(),
            },
            ErrorCode::OllpRetryRequired,
            ErrorCode::ConflictRetry,
            ErrorCode::SerializationConflict {
                detail: "occ".into(),
            },
            ErrorCode::StalePinnedSchema {
                detail: "stale".into(),
            },
            ErrorCode::TransactionRollback {
                detail: "abort".into(),
            },
            ErrorCode::CoreFailStopped {
                core_id: 0,
                detail: "halted".into(),
            },
            ErrorCode::DeadlineExceeded,
            ErrorCode::ExpiredBeforeExecution,
            ErrorCode::RollbackFailed {
                entry_index: 0,
                detail: "undo".into(),
                cause: None,
            },
            ErrorCode::SyncRejected {
                violation: ViolationType::PermissionDenied,
                applied_seq: 1,
                provenance: prov(),
            },
            ErrorCode::SyncNotApplied {
                hold: SyncHold::Gap { expected: 1 },
                applied_seq: 0,
            },
            ErrorCode::NotFound,
            ErrorCode::CrdtFrontierMismatch {
                expected: [0; 32],
                actual: [1; 32],
            },
            ErrorCode::DuplicateWrite,
            ErrorCode::PeriodLockMisconfigured {
                collection: "ledger".into(),
                ref_table: "periods".into(),
                status_column: "state".into(),
                row_identity: "2026-01".into(),
            },
            ErrorCode::RetentionViolation {
                collection: "audit".into(),
            },
            ErrorCode::LegalHoldActive {
                collection: "audit".into(),
            },
            ErrorCode::CounterFault {
                collection: "cnt".into(),
                fault: CounterFault::IntegerOverflow,
            },
            ErrorCode::InsufficientBalance {
                collection: "acct".into(),
                detail: "low".into(),
            },
            ErrorCode::RecursionDepthExceeded {
                cte_name: "r".into(),
                max_depth: 10,
            },
            ErrorCode::ActiveSqlTransaction {
                detail: "in txn".into(),
            },
            ErrorCode::DependentObjectsExist {
                object: "orders".into(),
                detail: "deps".into(),
            },
            ErrorCode::UndefinedObject {
                object: "seq".into(),
            },
            ErrorCode::ObjectNotInPrerequisiteState {
                object: "idx".into(),
                detail: "building".into(),
            },
        ];
        for code in non_terminal {
            assert_eq!(
                classify_sync_refusal(&code, "orders"),
                None,
                "must stay non-terminal: {code:?}"
            );
        }
    }
}
