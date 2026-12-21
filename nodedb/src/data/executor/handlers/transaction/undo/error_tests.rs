use super::*;

#[test]
fn a_failed_reverse_write_keeps_its_typed_cause() {
    let cause = crate::Error::Storage {
        engine: "sparse".into(),
        detail: "commit".into(),
    };
    let code = ErrorCode::from(UndoError::failed(3, "restoring row r1", cause));
    match code {
        ErrorCode::RollbackFailed {
            entry_index,
            detail,
            cause: Some(cause),
        } => {
            assert_eq!(entry_index, 3);
            assert_eq!(detail, "restoring row r1");
            assert!(matches!(*cause, ErrorCode::Internal { .. }));
        }
        other => panic!("expected RollbackFailed with a cause, got {other:?}"),
    }
}

#[test]
fn a_state_mismatch_carries_no_cause() {
    let code = ErrorCode::from(UndoError::mismatch(0, "vector index missing"));
    assert!(matches!(
        code,
        ErrorCode::RollbackFailed {
            entry_index: 0,
            cause: None,
            ..
        }
    ));
}

#[test]
fn a_data_plane_cause_keeps_its_code() {
    let cause = crate::Error::DataPlane(ErrorCode::DivisionByZero);
    let code = ErrorCode::from(UndoError::failed(1, "x", cause));
    assert!(matches!(
        code,
        ErrorCode::RollbackFailed { cause: Some(c), .. } if *c == ErrorCode::DivisionByZero
    ));
}
