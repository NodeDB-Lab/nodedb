use super::*;

#[test]
fn policy_and_constraint_verdicts_abort_the_record() {
    assert!(write_definitely_not_applied(&ErrorCode::RejectedAuthz {
        resource: "RLS write policy on 'orders' rejected the row".into(),
    }));
    assert!(write_definitely_not_applied(
        &ErrorCode::RejectedConstraint {
            constraint: "unique".into(),
            detail: "duplicate key".into(),
        }
    ));
    assert!(write_definitely_not_applied(
        &ErrorCode::TypeGuardViolation {
            collection: "orders".into(),
            detail: "qty must be int".into(),
        }
    ));
    assert!(write_definitely_not_applied(
        &ErrorCode::AppendOnlyViolation {
            collection: "ledger".into(),
        }
    ));
}

/// A dispatcher capacity refusal enqueued nothing, so the record aborts.
#[test]
fn dispatch_capacity_refusal_aborts_the_record() {
    assert!(write_definitely_not_applied(&ErrorCode::DispatchCapacity {
        reason: "core 0 queue is full at 64 requests".into(),
    }));
}

#[test]
fn pre_apply_backpressure_aborts_the_record_and_is_not_final() {
    let code = ErrorCode::Backpressure {
        engine: "document_strict".into(),
    };
    assert!(write_definitely_not_applied(&code));
    assert!(!refusal_is_final(&code));
}

/// A task that expired before its core started it ran nothing, so the
/// record aborts. A redelivery can still run it, so the refusal is not
/// final.
#[test]
fn a_task_that_never_started_aborts_the_record_but_is_not_final() {
    assert!(write_definitely_not_applied(
        &ErrorCode::ExpiredBeforeExecution
    ));
    assert!(!refusal_is_final(&ErrorCode::ExpiredBeforeExecution));
}

/// The asymmetry that keeps this safe: an ambiguous outcome must never
/// produce an abort, because the write it will erase can have landed.
#[test]
fn ambiguous_outcomes_never_abort_the_record() {
    assert!(!write_definitely_not_applied(&ErrorCode::DeadlineExceeded));
    assert!(!write_definitely_not_applied(&ErrorCode::RollbackFailed {
        entry_index: 3,
        detail: "undo failed".into(),
        cause: None,
    }));
    assert!(!write_definitely_not_applied(
        &ErrorCode::ResourcesExhausted
    ));
    assert!(!write_definitely_not_applied(&ErrorCode::Internal {
        detail: "io_uring".into(),
    }));
    assert!(!write_definitely_not_applied(&ErrorCode::DuplicateWrite));
}

#[test]
fn a_constraint_verdict_is_final_and_a_retryable_one_is_not() {
    assert!(refusal_is_final(&ErrorCode::RejectedPrevalidation {
        reason: "sub-record does not decode".into(),
    }));
    assert!(!refusal_is_final(&ErrorCode::RetryableRefusal {
        reason: "install rolled back".into(),
    }));
    assert!(!refusal_is_final(&ErrorCode::DispatchCapacity {
        reason: "core 0 queue is full".into(),
    }));
    assert!(!refusal_is_final(&ErrorCode::Internal {
        detail: "io_uring".into(),
    }));
}
