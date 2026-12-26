// SPDX-License-Identifier: Apache-2.0

use super::*;

fn call(name: &str, args: Vec<Value>) -> Value {
    try_eval(name, &args)
        .expect("math function")
        .expect("no fault")
}

fn dec(text: &str) -> Value {
    Value::Decimal(Decimal::from_str_exact(text).expect("decimal"))
}

/// A whole float8 result stays a float.
#[test]
fn float_results_stay_float() {
    assert_eq!(call("sqrt", vec![Value::Integer(4)]), Value::Float(2.0));
    assert_eq!(
        call("power", vec![Value::Integer(2), Value::Integer(3)]),
        Value::Float(8.0)
    );
    assert_eq!(call("ceil", vec![Value::Float(1.2)]), Value::Float(2.0));
    assert_eq!(call("floor", vec![Value::Integer(3)]), Value::Float(3.0));
    assert_eq!(call("sign", vec![Value::Float(-2.5)]), Value::Float(-1.0));
    assert_eq!(call("exp", vec![Value::Integer(0)]), Value::Float(1.0));
    assert_eq!(
        try_eval("sqrt", &[Value::Integer(-1)]).expect("sqrt"),
        Err(EvalError::MathDomain(
            crate::expr::MathDomain::SqrtOfNegative
        ))
    );
}

/// `abs` keeps its argument's type.
#[test]
fn abs_keeps_the_argument_type() {
    assert_eq!(call("abs", vec![Value::Integer(-5)]), Value::Integer(5));
    assert_eq!(call("abs", vec![dec("-1.50")]), dec("1.50"));
    assert_eq!(call("abs", vec![Value::Float(-2.0)]), Value::Float(2.0));
    assert_eq!(
        try_eval("abs", &[Value::Integer(i64::MIN)]).expect("abs"),
        Err(EvalError::OutOfRange(OutOfRange::Bigint))
    );
}

/// Over a numeric, ceil, floor, sign and round are exact numerics.
#[test]
fn numeric_math_is_exact() {
    assert_eq!(call("ceil", vec![dec("1.2")]), dec("2"));
    assert_eq!(call("floor", vec![dec("-1.2")]), dec("-2"));
    assert_eq!(call("sign", vec![dec("-0.5")]), dec("-1"));
    // round(numeric) ties away from zero; round(float8) ties to even.
    assert_eq!(call("round", vec![dec("2.5")]), dec("3"));
    assert_eq!(call("round", vec![Value::Float(2.5)]), Value::Float(2.0));
    let Value::Decimal(r) = call("round", vec![dec("1.005"), Value::Integer(2)]) else {
        panic!("round(numeric, int) is numeric");
    };
    assert_eq!(r.to_string(), "1.01");
    assert_eq!(
        call("round", vec![Value::Integer(7), Value::Integer(1)]),
        dec("7.0")
    );
}

/// `log(x)` is base 10, `log(b, x)` base `b` and numeric, `ln` base e.
#[test]
fn logarithms() {
    assert_eq!(call("log", vec![Value::Integer(100)]), Value::Float(2.0));
    assert_eq!(
        call("log", vec![Value::Integer(2), Value::Integer(8)]),
        dec("3.0000000000000000")
    );
    assert_eq!(call("ln", vec![Value::Integer(1)]), Value::Float(0.0));
}

/// A decimal argument makes the call numeric, at PostgreSQL's scale.
#[test]
fn numeric_arguments_compute_as_numeric() {
    let text = |name: &str, args: Vec<Value>| match call(name, args) {
        Value::Decimal(d) => d.to_string(),
        other => panic!("{name} over a numeric is numeric, got {other:?}"),
    };
    assert_eq!(text("sqrt", vec![dec("16.0")]), "4.000000000000000");
    assert_eq!(text("exp", vec![dec("1.0")]), "2.7182818284590452");
    assert_eq!(text("ln", vec![dec("2.0")]), "0.6931471805599453");
    assert_eq!(text("log", vec![dec("100")]), "2.0000000000000000");
    assert_eq!(text("log10", vec![dec("1000")]), "3.0000000000000000");
    assert_eq!(
        text("power", vec![dec("2"), Value::Integer(3)]),
        "8.0000000000000000"
    );
    // A float argument makes it float8.
    assert_eq!(
        call("power", vec![dec("2"), Value::Float(3.0)]),
        Value::Float(8.0)
    );
}

#[test]
fn round_with_negative_places_rounds_to_tens() {
    assert_eq!(
        call("round", vec![dec("1234.5"), Value::Integer(-2)]),
        dec("1200")
    );
    assert_eq!(
        call("round", vec![Value::Integer(1250), Value::Integer(-2)]),
        dec("1300")
    );
    assert_eq!(
        call("round", vec![dec("-1250"), Value::Integer(-2)]),
        dec("-1300")
    );
    assert_eq!(
        call("round", vec![Value::Float(1234.0), Value::Integer(-1)]),
        Value::Float(1230.0)
    );
    assert_eq!(
        call("round", vec![dec("15"), Value::Integer(-40)]),
        dec("0")
    );
}

#[test]
fn round_past_the_decimal_range_is_zero_or_out_of_range() {
    let round = |value: &str, places: i64, mode: Option<&str>| {
        let mut args = vec![dec(value), Value::Integer(places)];
        args.extend(mode.map(|m| Value::String(m.into())));
        try_eval("round", &args).expect("known function")
    };
    // Rounds toward zero: zero.
    assert_eq!(round("5", -40, None), Ok(dec("0")));
    assert_eq!(round("5", -40, Some("FLOOR")), Ok(dec("0")));
    assert_eq!(round("-5", -40, Some("CEIL")), Ok(dec("0")));
    assert_eq!(
        round("40000000000000000000000000000", -29, None),
        Ok(dec("0"))
    );
    // Rounds away from zero to a unit past the range: an error.
    let out_of_range = Err(EvalError::OutOfRange(OutOfRange::Numeric));
    assert_eq!(round("5", -40, Some("CEIL")), out_of_range);
    assert_eq!(round("-5", -40, Some("FLOOR")), out_of_range);
    assert_eq!(
        round("60000000000000000000000000000", -29, None),
        out_of_range
    );
    // A tie at half the unit follows the tie rule.
    assert_eq!(
        round("50000000000000000000000000000", -29, Some("HALF_EVEN")),
        Ok(dec("0"))
    );
    assert_eq!(
        round("50000000000000000000000000000", -29, None),
        out_of_range
    );
}

#[test]
fn round_ceiling_and_floor_modes_respect_sign() {
    assert_eq!(
        call(
            "round",
            vec![dec("-1.2"), Value::Integer(0), Value::String("CEIL".into())]
        ),
        dec("-1")
    );
    assert_eq!(
        call(
            "round",
            vec![
                dec("-1.2"),
                Value::Integer(0),
                Value::String("CEILING".into())
            ]
        ),
        dec("-1")
    );
    assert_eq!(
        call(
            "round",
            vec![dec("1.2"), Value::Integer(0), Value::String("CEIL".into())]
        ),
        dec("2")
    );
    assert_eq!(
        call(
            "round",
            vec![
                Value::Float(-1.2),
                Value::Integer(0),
                Value::String("CEIL".into())
            ]
        ),
        Value::Float(-1.0)
    );
    assert_eq!(
        call(
            "round",
            vec![
                dec("-1.2"),
                Value::Integer(0),
                Value::String("FLOOR".into())
            ]
        ),
        dec("-2")
    );
    assert_eq!(
        call(
            "round",
            vec![dec("1.2"), Value::Integer(0), Value::String("FLOOR".into())]
        ),
        dec("1")
    );
}

#[test]
fn round_rejects_unknown_mode_and_large_places_do_not_truncate() {
    let err = try_eval(
        "round",
        &[dec("1.5"), Value::Integer(0), Value::String("BOGUS".into())],
    )
    .expect("known function")
    .unwrap_err();
    assert!(matches!(
        err,
        EvalError::ArgumentValue {
            function: "round",
            position: 3,
            ..
        }
    ));

    let nan_err = try_eval(
        "round",
        &[
            Value::Float(f64::NAN),
            Value::Integer(0),
            Value::String("BOGUS".into()),
        ],
    )
    .expect("known function")
    .unwrap_err();
    assert!(matches!(
        nan_err,
        EvalError::ArgumentValue {
            function: "round",
            position: 3,
            ..
        }
    ));

    assert_eq!(
        call("round", vec![dec("1.23456"), Value::Integer(1i64 << 32)]),
        dec("1.23456")
    );
}

#[test]
fn float_log_base_checks_domain_and_division_by_zero() {
    assert_eq!(
        try_eval("log", &[Value::Float(1.0), Value::Float(5.0)]).expect("log"),
        Err(EvalError::DivisionByZero)
    );
    assert_eq!(
        try_eval("log", &[Value::Float(1.0), Value::Float(1.0)]).expect("log"),
        Err(EvalError::DivisionByZero)
    );
    assert_eq!(
        try_eval("log", &[Value::Float(-1.0), Value::Float(0.0)]).expect("log"),
        Err(EvalError::MathDomain(
            crate::expr::MathDomain::LogOfNegative
        ))
    );
    assert!(matches!(
        call("sign", vec![Value::Float(f64::NAN)]),
        Value::Float(v) if v.is_nan()
    ));
    assert!(matches!(
        call("log", vec![Value::Float(1.0), Value::Float(f64::NAN)]),
        Value::Float(v) if v.is_nan()
    ));
    assert!(matches!(
        call("log", vec![Value::Float(f64::NAN), Value::Float(1.0)]),
        Value::Float(v) if v.is_nan()
    ));
    assert!(matches!(
        call("log", vec![Value::Float(0.5), Value::Float(1.0)]),
        Value::Float(v) if v == 0.0 && v.is_sign_positive()
    ));
    assert!(matches!(
        call("power", vec![Value::Float(-2.0), Value::Float(f64::NAN)]),
        Value::Float(v) if v.is_nan()
    ));
}
