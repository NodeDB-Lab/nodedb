use super::*;

/// Each evaluation failure takes the Data-Plane code of its own class.
#[test]
fn eval_errors_take_the_code_of_their_class() {
    assert!(matches!(
        ErrorCode::from(EvalError::Overflow { op: "addition" }),
        ErrorCode::DataException { .. }
    ));
    assert!(matches!(
        ErrorCode::from(EvalError::NonBooleanCondition),
        ErrorCode::BadRequest { .. }
    ));
    assert_eq!(
        ErrorCode::from(EvalError::Unsupported {
            detail: "lateral".into()
        }),
        ErrorCode::Unsupported {
            detail: "lateral".into()
        }
    );
    assert_eq!(
        ErrorCode::from(EvalError::DivisionByZero),
        ErrorCode::DivisionByZero
    );
}
