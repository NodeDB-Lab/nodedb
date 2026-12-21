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
