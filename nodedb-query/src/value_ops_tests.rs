// SPDX-License-Identifier: Apache-2.0

use super::*;

#[test]
fn coerced_eq_mixed_types() {
    assert!(!coerced_eq(&Value::Integer(5), &Value::String("5".into())));
    assert!(coerced_eq(&Value::Integer(5), &Value::Float(5.0)));
    assert!(!coerced_eq(&Value::Integer(5), &Value::String("6".into())));
}

/// A bool compares only with a bool. Against a number it is neither
/// equal nor ordered, so the predicate is NULL.
#[test]
fn a_bool_against_a_number_is_incomparable() {
    assert!(!coerced_eq(&Value::Bool(true), &Value::Integer(1)));
    assert!(!coerced_eq(&Value::Bool(false), &Value::Integer(0)));
    assert_eq!(Value::Bool(true).sql_order(&Value::Integer(0)), None);
    assert!(coerced_eq(&Value::Bool(true), &Value::Bool(true)));
}

/// Text that reads as no number has no order against a number. Two
/// strings compare as text bytes.
#[test]
fn predicate_order_has_no_display_text_fallback() {
    let abc = Value::String("abc".into());
    assert_eq!(abc.sql_order(&Value::Integer(5)), None);
    assert_eq!(
        Value::String("10".into()).sql_order(&Value::String("9".into())),
        Some(Ordering::Less)
    );
    assert_eq!(
        Value::String("10".into()).sql_order(&Value::Integer(9)),
        None
    );
}

#[test]
fn compare_numeric_coercion() {
    assert_eq!(
        compare_values(&Value::Integer(5), &Value::String("4".into())),
        Ordering::Greater
    );
}

/// `2^53 + 1` and `2^53` collapse to one `f64`. Integers compare exactly.
#[test]
fn integers_past_two_pow_53_compare_exactly() {
    let above = Value::Integer(9_007_199_254_740_993);
    let at = Value::Integer(9_007_199_254_740_992);
    assert!(!coerced_eq(&above, &at));
    assert_eq!(above.sql_order(&at), Some(Ordering::Greater));
    assert_eq!(at.sql_order(&above), Some(Ordering::Less));
    // Nanosecond timestamps one tick apart.
    let t0 = Value::Integer(1_700_000_000_000_000_001);
    let t1 = Value::Integer(1_700_000_000_000_000_002);
    assert!(!coerced_eq(&t0, &t1));
    assert_eq!(t0.sql_order(&t1), Some(Ordering::Less));
    assert_eq!(
        Value::Integer(i64::MAX).sql_order(&Value::Integer(i64::MAX - 1)),
        Some(Ordering::Greater)
    );
}

#[test]
fn integer_against_float_compares_without_rounding() {
    let above = Value::Integer(9_007_199_254_740_993);
    let float = Value::Float(9_007_199_254_740_992.0);
    assert!(!coerced_eq(&above, &float));
    assert_eq!(above.sql_order(&float), Some(Ordering::Greater));
    assert_eq!(float.sql_order(&above), Some(Ordering::Less));
    assert_eq!(
        Value::Integer(2).sql_order(&Value::Float(2.5)),
        Some(Ordering::Less)
    );
    assert_eq!(
        Value::Integer(-2).sql_order(&Value::Float(-2.5)),
        Some(Ordering::Greater)
    );
    assert!(coerced_eq(&Value::Integer(3), &Value::Float(3.0)));
    // `i64::MAX` rounds up to `2^63` as an `f64`, so it is below that float.
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    assert_eq!(
        Value::Integer(i64::MAX).sql_order(&Value::Float(TWO_POW_63)),
        Some(Ordering::Less)
    );
    assert_eq!(
        Value::Integer(i64::MIN).sql_order(&Value::Float(-TWO_POW_63)),
        Some(Ordering::Equal)
    );
    assert_eq!(
        Value::Integer(i64::MIN).sql_order(&Value::Float(f64::NEG_INFINITY)),
        Some(Ordering::Greater)
    );
    assert_eq!(
        Value::Integer(0).sql_order(&Value::Float(f64::NAN)),
        Some(Ordering::Less)
    );
}

/// NaN sorts above every number and equals NaN, so a sort is total.
#[test]
fn nan_sorts_above_every_number() {
    let nan = Value::Float(f64::NAN);
    assert_eq!(
        compare_values(&nan, &Value::Float(f64::INFINITY)),
        Ordering::Greater
    );
    assert_eq!(
        compare_values(&Value::Integer(i64::MAX), &nan),
        Ordering::Less
    );
    assert_eq!(
        compare_values(&Value::Decimal(rust_decimal::Decimal::MAX), &nan),
        Ordering::Less
    );
    assert_eq!(compare_values(&nan, &nan), Ordering::Equal);
    assert!(coerced_eq(&nan, &Value::Float(f64::NAN)));
    let mut values = [
        nan.clone(),
        Value::Integer(3),
        Value::Float(f64::NEG_INFINITY),
        nan.clone(),
        Value::Float(0.5),
    ];
    values.sort_by(compare_values);
    assert_eq!(values[0], Value::Float(f64::NEG_INFINITY));
    assert_eq!(values[1], Value::Float(0.5));
    assert_eq!(values[2], Value::Integer(3));
    assert!(matches!(values[3], Value::Float(f) if f.is_nan()));
    assert!(matches!(values[4], Value::Float(f) if f.is_nan()));
}

/// Fractional decimals and decimal text compare exactly, never through
/// `f64`.
#[test]
fn fractional_decimals_compare_exactly() {
    use std::str::FromStr;
    let low = rust_decimal::Decimal::from_str("12345678901234567.01").unwrap();
    let high = rust_decimal::Decimal::from_str("12345678901234567.02").unwrap();
    assert_eq!(
        Value::Decimal(low).sql_order(&Value::Decimal(high)),
        Some(Ordering::Less)
    );
    assert!(!coerced_eq(&Value::Decimal(low), &Value::Decimal(high)));
    let low_text = Value::String("12345678901234567.01".into());
    let high_text = Value::String("12345678901234567.02".into());
    assert_eq!(compare_values(&high_text, &low_text), Ordering::Greater);
    assert!(!coerced_eq(&low_text, &high_text));
    assert!(!coerced_eq(&low_text, &Value::Decimal(low)));
    let half = rust_decimal::Decimal::from_str("9007199254740993.5").unwrap();
    assert_eq!(
        Value::Decimal(half).sql_order(&Value::Integer(9_007_199_254_740_993)),
        Some(Ordering::Greater)
    );
    assert_eq!(
        Value::Integer(9_007_199_254_740_994).sql_order(&Value::Decimal(half)),
        Some(Ordering::Greater)
    );
}

/// A `u64` above `i64::MAX` is an integral `Decimal`, which compares
/// exactly against integers instead of rounding through `f64`.
#[test]
fn integral_decimals_compare_exactly() {
    let u_max = Value::from_u64(u64::MAX);
    let u_max_less_one = Value::from_u64(u64::MAX - 1);
    assert_eq!(u_max_less_one.sql_order(&u_max), Some(Ordering::Less));
    assert!(!coerced_eq(&u_max_less_one, &u_max));
    assert_eq!(
        u_max.sql_order(&Value::Integer(i64::MAX)),
        Some(Ordering::Greater)
    );
    let two_pow_63 = Value::from_u64(1 << 63);
    assert_eq!(
        two_pow_63.sql_order(&Value::Integer(i64::MAX)),
        Some(Ordering::Greater)
    );
    assert_eq!(
        Value::Decimal(rust_decimal::Decimal::new(15, 1)).sql_order(&Value::Integer(1)),
        Some(Ordering::Greater)
    );
}

#[test]
fn integer_strings_compare_exactly_against_integers() {
    let text = Value::String("9007199254740993".into());
    assert!(!coerced_eq(&text, &Value::Integer(9_007_199_254_740_992)));
    assert!(!coerced_eq(&text, &Value::Integer(9_007_199_254_740_993)));
    assert!(!coerced_eq(
        &Value::String("5.0".into()),
        &Value::Integer(5)
    ));
}

#[test]
fn instants_compare_by_micros_against_instants_and_iso_strings() {
    let earlier = Value::NaiveDateTime(nodedb_types::NdbDateTime::from_micros(
        1_583_402_400_000_000,
    ));
    let later = Value::DateTime(nodedb_types::NdbDateTime::from_micros(
        1_583_406_000_000_000,
    ));
    assert_eq!(compare_values(&earlier, &later), Ordering::Less);
    assert_eq!(
        compare_values(&later, &Value::String("2020-03-05 10:00:00".into())),
        Ordering::Greater
    );
    assert!(coerced_eq(
        &earlier,
        &Value::String("2020-03-05T10:00:00Z".into())
    ));
    assert!(!coerced_eq(&earlier, &later));
}

/// An instant against a bare integer has no order on the predicate path
/// and sorts as equal on the extremum path.
#[test]
fn an_instant_against_an_integer_is_unordered_for_predicates() {
    let at = Value::NaiveDateTime(nodedb_types::NdbDateTime::from_micros(
        1_583_402_400_000_000,
    ));
    assert_eq!(at.sql_order(&Value::Integer(5)), None);
    assert_eq!(Value::Integer(5).sql_order(&at), None);
    assert_eq!(compare_values(&at, &Value::Integer(5)), Ordering::Equal);
}

#[test]
fn truthiness() {
    assert!(is_truthy(&Value::Bool(true)));
    assert!(!is_truthy(&Value::Bool(false)));
    assert!(!is_truthy(&Value::Null));
    assert!(is_truthy(&Value::Integer(1)));
    assert!(!is_truthy(&Value::Integer(0)));
    assert!(is_truthy(&Value::String("hello".into())));
    assert!(!is_truthy(&Value::String(String::new())));
}

#[test]
fn to_value_number_nan() {
    assert_eq!(to_value_number(f64::NAN), Value::Null);
}

#[test]
fn to_value_number_whole_is_float() {
    assert_eq!(to_value_number(42.0), Value::Float(42.0));
}

#[test]
fn to_value_number_float() {
    assert_eq!(to_value_number(3.15), Value::Float(3.15));
}

/// A sort orders a decimal against a float exactly, while a predicate
/// reads the decimal as its nearest float, as PostgreSQL casts it.
#[test]
fn sort_order_is_exact_and_predicate_order_casts_decimal() {
    let tenth = Value::Decimal("0.1".parse().unwrap());
    assert_eq!(tenth.sql_order(&Value::Float(0.1)), Some(Ordering::Equal));
    assert!(coerced_eq(&tenth, &Value::Float(0.1)));
    assert_eq!(compare_values(&tenth, &Value::Float(0.1)), Ordering::Less);
    let mut values = [
        Value::Decimal(rust_decimal::Decimal::from_i128_with_scale(
            90071992547409930001,
            4,
        )),
        Value::Integer(9_007_199_254_740_993),
        Value::Float(9_007_199_254_740_992.0),
    ];
    values.sort_by(compare_sort_values);
    assert_eq!(values[0], Value::Float(9_007_199_254_740_992.0));
    assert_eq!(values[1], Value::Integer(9_007_199_254_740_993));
    assert!(matches!(values[2], Value::Decimal(_)));
}

/// `"10" < "9"` as text and `9 < 10` as numbers, so an order that reads
/// text beside a number as a number has a cycle.
#[test]
fn sort_order_is_total_over_mixed_types() {
    let text = |s: &str| Value::String(s.into());
    let at = |micros| Value::DateTime(nodedb_types::NdbDateTime::from_micros(micros));
    let values = [
        text("10"),
        text("9"),
        Value::Integer(9),
        Value::Integer(10),
        Value::Float(9.5),
        Value::Bool(true),
        at(0),
        at(1_583_402_400_000_000),
        text("1999-01-01"),
        text("abc"),
        Value::Array(vec![Value::Integer(1)]),
    ];
    for a in &values {
        for b in &values {
            assert_eq!(
                compare_sort_values(a, b),
                compare_sort_values(b, a).reverse()
            );
            for c in &values {
                if compare_sort_values(a, b) != Ordering::Greater
                    && compare_sort_values(b, c) != Ordering::Greater
                {
                    assert_ne!(
                        compare_sort_values(a, c),
                        Ordering::Greater,
                        "{a:?} <= {b:?} <= {c:?}"
                    );
                }
            }
        }
    }
    assert_eq!(
        compare_extremum_values(&text("9.5"), &Value::Integer(10)),
        Ordering::Less
    );
}
