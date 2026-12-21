use super::*;

/// A refusal that proves nothing applied cancels the record, final or
/// not, as the live funnel cancels it. An ambiguous failure keeps it.
/// A refusal of this node decides nothing.
#[test]
fn the_verdict_follows_the_live_funnel() {
    let constraint = ErrorCode::RejectedConstraint {
        constraint: "unique".into(),
        detail: "duplicate key".into(),
    };
    assert_eq!(
        outcome_of_refusal(&constraint),
        Some(BootVerdictOutcome::Refused {
            final_refusal: true
        })
    );
    let conflict = ErrorCode::SerializationConflict {
        detail: "moved".into(),
    };
    assert_eq!(
        outcome_of_refusal(&conflict),
        Some(BootVerdictOutcome::Refused {
            final_refusal: false
        })
    );
    let internal = ErrorCode::Internal {
        detail: "io".into(),
    };
    assert_eq!(
        outcome_of_refusal(&internal),
        Some(BootVerdictOutcome::Passed)
    );
    let unreadable = ErrorCode::RetryableRefusal {
        reason: "chunks unreadable".into(),
    };
    assert_eq!(outcome_of_refusal(&unreadable), None);
}
