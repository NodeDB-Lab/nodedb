use super::*;

fn transaction_failure() -> TriggerActionError {
    TriggerActionError::Transaction {
        source: SystemTxnError::Commit {
            detail: "serialization failure against a concurrent write".to_owned(),
            code: None,
        },
    }
}

#[test]
fn a_malformed_template_is_not_retried() {
    let error = TriggerActionError::Rejected {
        source: TriggerRenderError::QuotedPlaceholder,
    };
    assert!(
        !error.is_retryable(),
        "the same template renders the same way every time"
    );
}

#[test]
fn a_planning_failure_is_retried() {
    let error = TriggerActionError::Plan {
        source: crate::Error::Internal {
            detail: "planner unavailable".into(),
        },
    };
    assert!(error.is_retryable());
}

#[test]
fn lease_admission_is_retried() {
    let error = TriggerActionError::LeaseAdmission {
        source: crate::Error::RetryableSchemaChanged {
            descriptor: "orders".into(),
        },
    };
    assert!(error.is_retryable());
}

#[test]
fn a_failed_transaction_is_retried_because_it_applied_nothing() {
    assert!(transaction_failure().is_retryable());
}

#[test]
fn a_planning_failure_keeps_its_underlying_error() {
    let error = TriggerActionError::Plan {
        source: crate::Error::RetryableSchemaChanged {
            descriptor: "orders".into(),
        },
    };
    match crate::Error::from(error) {
        crate::Error::RetryableSchemaChanged { descriptor } => {
            assert_eq!(descriptor, "orders");
        }
        other => panic!("expected the planner error to survive, got {other:?}"),
    }
}

/// A commit abort keeps the Data-Plane verdict that decided it.
#[test]
fn a_failed_transaction_keeps_its_abort_code() {
    let error = TriggerActionError::Transaction {
        source: SystemTxnError::Commit {
            detail: "serialization failure against a concurrent write".to_owned(),
            code: Some(Box::new(crate::bridge::envelope::ErrorCode::ConflictRetry)),
        },
    };
    match crate::Error::from(error) {
        crate::Error::DataPlane(crate::bridge::envelope::ErrorCode::ConflictRetry) => {}
        other => panic!("expected the abort code to survive, got {other:?}"),
    }
}

/// A commit that failed to dispatch keeps the dispatch error.
#[test]
fn a_failed_commit_dispatch_keeps_its_error() {
    let error = TriggerActionError::Transaction {
        source: SystemTxnError::CommitFailed {
            source: crate::Error::DeadlineExceeded {
                request_id: crate::types::RequestId::new(1),
            },
        },
    };
    assert!(matches!(
        crate::Error::from(error),
        crate::Error::DeadlineExceeded { .. }
    ));
}

#[test]
fn a_render_failure_reports_as_a_bad_request() {
    let error = TriggerActionError::Rejected {
        source: TriggerRenderError::UnterminatedQuote,
    };
    assert!(matches!(
        crate::Error::from(error),
        crate::Error::BadRequest { .. }
    ));
}
