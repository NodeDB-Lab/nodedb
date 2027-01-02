use super::*;

/// A number of either kind, compared by exact numeric value.
#[derive(Debug, Clone, Copy)]
enum Num {
    I(i64),
    U(u64),
    F(f64),
}

impl Num {
    fn encode(self) -> [u8; NUMBER_LEN] {
        match self {
            Num::I(v) => encode_i64(v),
            Num::U(v) => encode_u64(v),
            Num::F(v) => encode_f64(v),
        }
    }
}

/// Exact numeric comparison of an integer with a finite float.
fn cmp_int_float(int: i128, float: f64) -> std::cmp::Ordering {
    use std::cmp::Ordering;
    if float >= 2f64.powi(100) {
        return Ordering::Less;
    }
    if float <= -2f64.powi(100) {
        return Ordering::Greater;
    }
    let whole = float.floor();
    let whole_int = whole as i128;
    match int.cmp(&whole_int) {
        Ordering::Equal if float > whole => Ordering::Less,
        other => other,
    }
}

fn numeric_cmp(a: Num, b: Num) -> std::cmp::Ordering {
    let as_int = |n: Num| match n {
        Num::I(v) => Some(i128::from(v)),
        Num::U(v) => Some(i128::from(v)),
        Num::F(_) => None,
    };
    match (a, b) {
        (Num::F(x), Num::F(y)) => x.partial_cmp(&y).unwrap_or_else(|| {
            // NaN sorts above every number and equals itself.
            x.is_nan().cmp(&y.is_nan())
        }),
        (Num::F(x), other) => {
            let int = as_int(other).unwrap_or_default();
            if x.is_nan() {
                std::cmp::Ordering::Greater
            } else if x.is_infinite() {
                if x > 0.0 {
                    std::cmp::Ordering::Greater
                } else {
                    std::cmp::Ordering::Less
                }
            } else {
                cmp_int_float(int, x).reverse()
            }
        }
        (other, Num::F(_)) => numeric_cmp(b, other).reverse(),
        (x, y) => as_int(x).cmp(&as_int(y)),
    }
}

/// Edge values: around ±2^53, ±2^63, 2^64, fractions between large
/// consecutive integers, zeros, infinities and NaN.
fn edge_values() -> Vec<Num> {
    let p53 = 1i64 << 53;
    let mut out = vec![
        Num::I(i64::MIN),
        Num::I(i64::MIN + 1),
        Num::I(i64::MAX),
        Num::I(i64::MAX - 1),
        Num::U(u64::MAX),
        Num::U(u64::MAX - 1),
        Num::U(1 << 63),
        Num::U((1 << 63) + 1),
        Num::I(0),
        Num::I(1),
        Num::I(-1),
        Num::I(10),
        Num::I(11),
        Num::F(10.5),
        Num::F(11.0),
        Num::F(-10.5),
        Num::F(0.0),
        Num::F(-0.0),
        Num::F(0.5),
        Num::F(-0.5),
        Num::F(f64::MIN_POSITIVE),
        Num::F(-f64::MIN_POSITIVE),
        Num::F(f64::MAX),
        Num::F(f64::MIN),
        Num::F(f64::INFINITY),
        Num::F(f64::NEG_INFINITY),
        Num::F(f64::NAN),
        Num::F(-f64::NAN),
        Num::F(9_223_372_036_854_775_808.0),
        Num::F(-9_223_372_036_854_775_808.0),
        Num::F(18_446_744_073_709_551_616.0),
        Num::F(9_223_372_036_854_774_784.0),
    ];
    for base in [p53, -p53, 1i64 << 62, -(1i64 << 62)] {
        for delta in -3i64..=3 {
            out.push(Num::I(base + delta));
            out.push(Num::F((base + delta) as f64));
        }
        // A float strictly between two consecutive integers.
        out.push(Num::F(base as f64 / 4.0 + 0.5));
    }
    for v in [p53 - 1, p53 + 1, p53 + 3] {
        out.push(Num::F(v as f64 - 0.5));
    }
    out
}

#[test]
fn byte_order_matches_numeric_order_for_every_pair_of_edge_values() {
    let values = edge_values();
    for &a in &values {
        for &b in &values {
            assert_eq!(
                a.encode().cmp(&b.encode()),
                numeric_cmp(a, b),
                "{a:?} vs {b:?}"
            );
        }
    }
}

#[test]
fn eleven_sorts_above_ten_and_a_half() {
    assert!(encode_f64(10.5) < encode_i64(11));
    assert!(encode_i64(10) < encode_f64(10.5));
}

#[test]
fn equal_numbers_encode_equal() {
    assert_eq!(encode_i64(11), encode_f64(11.0));
    assert_eq!(encode_u64(11), encode_i64(11));
    assert_eq!(encode_f64(-0.0), encode_f64(0.0));
    assert_eq!(encode_f64(-0.0), encode_i64(0));
    assert_eq!(encode_f64(f64::NAN), encode_f64(-f64::NAN));
}

#[test]
fn integers_past_two_pow_53_stay_distinct() {
    let p53 = 1i64 << 53;
    assert!(encode_i64(p53) < encode_i64(p53 + 1));
    assert!(encode_i64(p53 + 1) < encode_f64((p53 + 2) as f64));
    assert!(encode_i64(i64::MAX - 1) < encode_i64(i64::MAX));
    assert!(encode_i64(i64::MAX) < encode_f64(9_223_372_036_854_775_808.0));
    assert!(encode_f64(-9_223_372_036_854_775_808.0) == encode_i64(i64::MIN));
}

#[test]
fn nan_sorts_above_infinity() {
    assert!(encode_f64(f64::INFINITY) < encode_f64(f64::NAN));
    assert!(encode_u64(u64::MAX) < encode_f64(f64::INFINITY));
}

#[test]
fn decode_returns_the_encoded_value() {
    for v in [i64::MIN, -(1 << 53) - 1, -1, 0, 1, (1 << 53) + 1, i64::MAX] {
        assert_eq!(
            decode(&encode_i64(v)),
            Some(SortNumber::Whole(i128::from(v)))
        );
    }
    assert_eq!(
        decode(&encode_u64(u64::MAX)),
        Some(SortNumber::Whole(i128::from(u64::MAX)))
    );
    assert_eq!(decode(&encode_f64(11.0)), Some(SortNumber::Whole(11)));
    assert_eq!(decode(&encode_f64(-0.0)), Some(SortNumber::Whole(0)));
    for v in [10.5, -10.5, f64::INFINITY, f64::NEG_INFINITY, 1e30] {
        assert_eq!(decode(&encode_f64(v)), Some(SortNumber::Float(v)));
    }
    assert!(matches!(
        decode(&encode_f64(f64::NAN)),
        Some(SortNumber::Float(v)) if v.is_nan()
    ));
}

#[test]
fn a_residual_on_a_fraction_is_not_a_value() {
    let mut bytes = encode_f64(10.5);
    bytes[NUMBER_LEN - 1] = 1;
    assert_eq!(decode(&bytes), None);
}

#[test]
fn decimals_order_exactly_across_all_types_and_past_two_pow_53() {
    use nodedb_types::numeric_cmp::{Numeric, cmp_numeric_total};
    use rust_decimal::Decimal;

    let dec = |s: &str| Decimal::from_str_exact(s).expect("decimal");
    let p53 = 1i64 << 53;
    let mixed = [
        Numeric::Float(f64::NEG_INFINITY),
        Numeric::Float(-1e300),
        Numeric::Decimal(Decimal::MIN),
        Numeric::Decimal(Decimal::MIN + Decimal::ONE),
        Numeric::Int(i128::from(i64::MIN)),
        Numeric::Int(i128::from(i64::MIN + 1)),
        Numeric::Decimal(dec("-9007199254740993.90")),
        Numeric::Decimal(dec("-9007199254740993.5")),
        Numeric::Decimal(dec("-9007199254740993.20")),
        Numeric::Int(i128::from(-p53 - 1)),
        Numeric::Decimal(dec("-9007199254740993.00")),
        Numeric::Int(i128::from(-p53)),
        Numeric::Decimal(dec("-2.000000000000000000000000001")),
        Numeric::Float(-2.0),
        Numeric::Decimal(dec("-2.00")),
        Numeric::Decimal(dec("-0.0000000000000000000000000001")),
        Numeric::Float(-0.0),
        Numeric::Int(0),
        Numeric::Decimal(dec("-0.00")),
        Numeric::Decimal(dec("0.00")),
        Numeric::Decimal(dec("0.0000000000000000000000000001")),
        Numeric::Decimal(dec("0.0000000000000000000000000002")),
        Numeric::Decimal(dec("0.1")),
        Numeric::Float(0.1),
        Numeric::Decimal(dec("1.0000000000000000000000000001")),
        Numeric::Decimal(dec("1.0000000000000000000000000002")),
        Numeric::Decimal(dec("10.50")),
        Numeric::Float(10.5),
        Numeric::Int(i128::from(p53)),
        Numeric::Int(i128::from(p53 + 1)),
        Numeric::Decimal(dec("9007199254740993.00")),
        Numeric::Decimal(dec("9007199254740993.20")),
        Numeric::Decimal(dec("9007199254740993.5")),
        Numeric::Decimal(dec("9007199254740993.90")),
        Numeric::Float((p53 + 2) as f64),
        Numeric::Int(i128::from(u64::MAX)),
        Numeric::Decimal(Decimal::from(u64::MAX)),
        Numeric::Decimal(dec("18446744073709551615.5")),
        Numeric::Decimal(Decimal::MAX - Decimal::ONE),
        Numeric::Decimal(Decimal::MAX),
        Numeric::Float(f64::INFINITY),
        Numeric::Float(f64::NAN),
    ];

    let encode_numeric = |n: Numeric| match n {
        Numeric::Int(v) => {
            if let Ok(i) = i64::try_from(v) {
                encode_i64(i)
            } else {
                encode_u64(u64::try_from(v).expect("u64"))
            }
        }
        Numeric::Float(f) => encode_f64(f),
        Numeric::Decimal(d) => encode_decimal(d),
    };

    for &a in &mixed {
        for &b in &mixed {
            assert_eq!(
                encode_numeric(a).cmp(&encode_numeric(b)),
                cmp_numeric_total(a, b),
                "{a:?} vs {b:?}"
            );
        }
    }

    assert!(encode_decimal(dec("9007199254740993.20")) < encode_decimal(dec("9007199254740993.5")));
    assert!(encode_decimal(dec("9007199254740993.5")) < encode_decimal(dec("9007199254740993.90")));
    assert_eq!(encode_decimal(dec("-0.00")), encode_i64(0));
    assert_eq!(
        encode_decimal(dec("9007199254740993.00")),
        encode_i64(p53 + 1)
    );
    assert_eq!(
        decode(&encode_decimal(dec("1714608000000.1"))),
        Some(SortNumber::Float(1_714_608_000_000.1))
    );
}
