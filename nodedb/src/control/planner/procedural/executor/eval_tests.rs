use super::*;

// ── Division/modulo by zero ─────────────────────────────────────────────

#[test]
fn integer_division_by_zero_signals_error() {
    assert_eq!(
        try_eval_constant("10 / 0"),
        Err(ConstEvalError::DivisionByZero)
    );
}

#[test]
fn integer_modulo_by_zero_signals_error() {
    assert_eq!(
        try_eval_constant("10 % 0"),
        Err(ConstEvalError::DivisionByZero)
    );
}

#[test]
fn float_division_by_zero_signals_error() {
    assert_eq!(
        try_eval_constant("10.0 / 0.0"),
        Err(ConstEvalError::DivisionByZero)
    );
}

/// Control: a non-zero divisor still computes normally.
#[test]
fn integer_division_by_nonzero_still_computes() {
    assert_eq!(
        try_eval_constant("10 / 2"),
        Ok(Some(nodedb_types::Value::Integer(5)))
    );
}

/// Control: an unrelated `None` case (unknown identifier) is unaffected
/// by the division-by-zero signal and still folds to `Ok(None)`.
#[test]
fn unknown_identifier_still_folds_to_none() {
    assert_eq!(try_eval_constant("some_unbound_identifier"), Ok(None));
}

#[test]
fn builtin_function_evaluates_and_unknown_function_errors() {
    assert_eq!(
        try_eval_constant("upper('ada')"),
        Ok(Some(nodedb_types::Value::String("ADA".to_string())))
    );
    assert!(matches!(
        try_eval_constant("no_such_udf_652(1)"),
        Err(ConstEvalError::UndefinedFunction(name)) if name == "no_such_udf_652"
    ));
}
