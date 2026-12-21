use super::*;

#[test]
fn a_definite_refusal_after_a_landed_write_keeps_the_records() {
    let answered = refusal_after_partial_apply(ErrorCode::RejectedAuthz {
        resource: "RLS write policy on 'orders' rejected the row".into(),
    });
    assert!(matches!(answered, ErrorCode::Internal { .. }));
    assert!(!write_definitely_not_applied(&answered));
}

#[test]
fn a_refusal_before_any_row_landed_stays_definite() {
    let code = ErrorCode::PeriodLocked {
        collection: "ledger".into(),
    };
    assert_eq!(refusal_after_rows(0, code.clone()), code);
    assert!(matches!(
        refusal_after_rows(1, code),
        ErrorCode::Internal { .. }
    ));
}

#[test]
fn a_code_that_keeps_the_records_passes_through() {
    assert_eq!(
        refusal_after_partial_apply(ErrorCode::DeadlineExceeded),
        ErrorCode::DeadlineExceeded
    );
}
