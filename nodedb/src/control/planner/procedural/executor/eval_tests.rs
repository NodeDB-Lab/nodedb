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

#[test]
fn decimal_literals_and_arithmetic_preserve_precision() {
    use nodedb_types::Value;
    use rust_decimal::Decimal;

    let dec = |s: &str| Value::Decimal(Decimal::from_str_exact(s).expect("decimal"));

    assert_eq!(
        eval_ops::parse_numeric_literal("123456789012345678.95"),
        Some(dec("123456789012345678.95"))
    );
    assert_eq!(
        eval_ops::parse_numeric_literal("-123456789012345678.95"),
        Some(dec("-123456789012345678.95"))
    );
    assert_eq!(
        eval_ops::parse_numeric_literal("+123456789012345678.95"),
        Some(dec("123456789012345678.95"))
    );
    assert_eq!(
        eval_ops::parse_numeric_literal("1.5e2"),
        Some(Value::Float(150.0))
    );
    assert_eq!(eval_ops::parse_numeric_literal("inf"), None);
    assert_eq!(eval_ops::parse_numeric_literal("NaN"), None);

    assert_eq!(
        try_eval_constant("123456789012345678.95 + 1"),
        Ok(Some(dec("123456789012345679.95")))
    );
    assert_eq!(
        try_eval_constant("123456789012345678.90 + 0.05"),
        Ok(Some(dec("123456789012345678.95")))
    );
    assert_eq!(
        try_eval_constant("-123456789012345678.95"),
        Ok(Some(dec("-123456789012345678.95")))
    );
    assert_eq!(
        try_eval_constant("-(-123456789012345678.95)"),
        Ok(Some(dec("123456789012345678.95")))
    );
    assert_eq!(
        try_eval_constant("123456789012345678.95 = 123456789012345678.94"),
        Ok(Some(Value::Bool(false)))
    );
    assert_eq!(
        try_eval_constant("123456789012345678.95 > 123456789012345678.94"),
        Ok(Some(Value::Bool(true)))
    );
    assert_eq!(
        try_eval_constant("1e2 + 0.5"),
        Ok(Some(Value::Float(100.5)))
    );
    assert_eq!(
        try_eval_constant("1e1 / 0e0"),
        Err(ConstEvalError::DivisionByZero)
    );
    assert_eq!(
        try_eval_constant("10.5 % 0"),
        Err(ConstEvalError::DivisionByZero)
    );
}
