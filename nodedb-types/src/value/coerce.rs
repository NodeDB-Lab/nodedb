// SPDX-License-Identifier: Apache-2.0

//! Type-coerced equality and ordering for `Value`.
//!
//! [`Value::sql_order`] is the one comparison rule every predicate path
//! derives from: the row evaluator, the filter paths, join keys and index
//! probes. Numbers compare through the shared order in
//! [`crate::numeric_cmp`].

use std::cmp::Ordering;

use super::core::Value;
use crate::numeric_cmp::{Numeric, cmp_numeric, decimal_reading, parse_numeric_str};

impl Value {
    /// The SQL order of two values: the one rule that `=`, `<>`, `<`, `<=`,
    /// `>`, `>=`, `IN`, `BETWEEN` and `IS [NOT] DISTINCT FROM` derive from.
    ///
    /// - NULL on either side has no order.
    /// - Two values of one kind compare natively. Integers, floats and
    ///   decimals are one numeric kind and compare exactly. NaN sorts above
    ///   every number and equals NaN.
    /// - Two strings compare as text bytes. Neither side reads as a number.
    /// - A string against a number, an instant or a UUID reads as that kind.
    ///   A string that does not read is incomparable.
    /// - Two arrays, and two ND cells, compare element by element. A shorter
    ///   prefix sorts first. A NULL or incomparable element pair makes the
    ///   whole pair NULL, unless an earlier element already decides.
    /// - Every other pair is incomparable: a bool against a number, a number
    ///   against an instant, an object, set, range, record, vector, geometry
    ///   or regex against anything.
    ///
    /// `None` is NULL or incomparable. Either makes every comparison
    /// operator NULL, so a predicate over the pair keeps no row.
    pub fn sql_order(&self, other: &Value) -> Option<Ordering> {
        match (self, other) {
            (Value::Null, _) | (_, Value::Null) => None,
            (Value::String(a), Value::String(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
            (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
            (Value::Bytes(a), Value::Bytes(b)) => Some(a.cmp(b)),
            (Value::Ulid(a), Value::Ulid(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
            (Value::Duration(a), Value::Duration(b)) => Some(a.micros.cmp(&b.micros)),
            (Value::Uuid(a), Value::Uuid(b)) => {
                Some(canonical_uuid_text(a).cmp(&canonical_uuid_text(b)))
            }
            (Value::Uuid(u), Value::String(s)) => {
                Some(canonical_uuid_text(u).cmp(&uuid_reading(s)?))
            }
            (Value::String(s), Value::Uuid(u)) => {
                Some(uuid_reading(s)?.cmp(&canonical_uuid_text(u)))
            }
            (Value::Array(a), Value::Array(b)) => sequence_order(a, b),
            (Value::ArrayCell(a), Value::ArrayCell(b)) => {
                match sequence_order(&a.coords, &b.coords)? {
                    Ordering::Equal => sequence_order(&a.attrs, &b.attrs),
                    decided => Some(decided),
                }
            }
            (a, b) => {
                if let (Some(x), Some(y)) = (numeric_reading(a), numeric_reading(b)) {
                    return Some(cmp_numeric(x, y));
                }
                match (datetime_micros(a), datetime_micros(b)) {
                    (Some(x), Some(y)) => Some(x.cmp(&y)),
                    _ => None,
                }
            }
        }
    }

    /// Whether `self` and `other` are equal under [`Value::sql_order`].
    ///
    /// Two NULLs are equal here, for callers that key on NULL. A SQL
    /// predicate checks NULL first, so NULL never equals a value there.
    pub fn eq_coerced(&self, other: &Value) -> bool {
        match (self, other) {
            (Value::Null, Value::Null) => true,
            _ => self.sql_order(other) == Some(Ordering::Equal),
        }
    }

    /// The hash bucket of this value under [`Value::eq_coerced`], for an
    /// equi-join or an index probe that must find every pair a WHERE `=`
    /// matches.
    ///
    /// Two values `eq_coerced` reports equal share a bucket. Two values in
    /// one bucket need not be equal (`'1.0'` and `'1'` as text, or two
    /// integers that round to one `f64`), so a join confirms each candidate
    /// with `eq_coerced`. `None` for a value that equals nothing, NULL
    /// included: it joins no row.
    ///
    /// A string reads first as a number, then as an instant, then as a
    /// UUID, then as text. A UUID string buckets under its canonical text.
    pub fn eq_coerced_bucket(&self) -> Option<EqCoercedBucket> {
        match self {
            Value::Null => None,
            Value::Bool(b) => Some(EqCoercedBucket::Bool(*b)),
            Value::ArrayCell(_) => Some(EqCoercedBucket::Cell),
            Value::Duration(d) => Some(EqCoercedBucket::Duration(d.micros)),
            // An array equals only an array of pairwise equal elements, so
            // it buckets under its elements' buckets. An element that equals
            // nothing makes the array equal nothing.
            Value::Array(items) => items
                .iter()
                .map(Value::eq_coerced_bucket)
                .collect::<Option<Vec<_>>>()
                .map(EqCoercedBucket::Array),
            other => {
                if let Some(n) = numeric_reading(other) {
                    return Some(EqCoercedBucket::Number(
                        crate::numeric_cmp::numeric_bucket_bits(n),
                    ));
                }
                if let Some(micros) = datetime_micros(other) {
                    return Some(EqCoercedBucket::Instant(micros));
                }
                match other {
                    Value::String(s) => Some(EqCoercedBucket::Text(
                        uuid_reading(s).unwrap_or_else(|| s.clone()),
                    )),
                    Value::Uuid(u) => Some(EqCoercedBucket::Text(canonical_uuid_text(u))),
                    Value::Ulid(u) => Some(EqCoercedBucket::Text(u.clone())),
                    Value::Bytes(b) => Some(EqCoercedBucket::Bytes(b.clone())),
                    _ => None,
                }
            }
        }
    }

    /// Coerced total ordering for sorting.
    ///
    /// [`Value::sql_order`] with an unordered pair placed as `Equal`, so a
    /// stable sort keeps such rows in their input order. Only for ORDER BY /
    /// MIN / MAX style paths that need an `Ordering` for every pair. A
    /// predicate uses `sql_order` so an unordered pair matches nothing.
    pub fn cmp_coerced(&self, other: &Value) -> Ordering {
        self.sql_order(other).unwrap_or(Ordering::Equal)
    }
}

/// The lexicographic order of two sequences under [`Value::sql_order`].
/// The first unequal element pair decides. A pair with no order before that
/// makes the whole order `None`. When every shared element is equal, the
/// shorter sequence sorts first.
fn sequence_order(a: &[Value], b: &[Value]) -> Option<Ordering> {
    for (x, y) in a.iter().zip(b.iter()) {
        match x.sql_order(y)? {
            Ordering::Equal => continue,
            decided => return Some(decided),
        }
    }
    Some(a.len().cmp(&b.len()))
}

/// A hash bucket of [`Value::eq_coerced`]. See [`Value::eq_coerced_bucket`].
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum EqCoercedBucket {
    Bool(bool),
    /// The `f64` bits a number rounds to (see
    /// [`crate::numeric_cmp::numeric_bucket_bits`]).
    Number(u64),
    /// Epoch microseconds of an instant.
    Instant(i64),
    /// Text that reads as neither a number nor an instant.
    Text(String),
    /// Every ND cell: cells compare structurally, so they share one bucket.
    Cell,
    /// Microseconds of a duration.
    Duration(i64),
    /// An array: the bucket of each element, in order.
    Array(Vec<EqCoercedBucket>),
    /// Bytes: equal to the same bytes only.
    Bytes(Vec<u8>),
}

/// The number a value denotes for coerced comparison: an integer, a float,
/// or a decimal. Strings and bools have no numeric reading here so `1` and
/// `'1'` never compare equal. `None` for anything else.
pub(super) fn numeric_reading(v: &Value) -> Option<Numeric> {
    match v {
        Value::Integer(i) => Some(Numeric::Int(i128::from(*i))),
        Value::Float(f) => Some(Numeric::Float(*f)),
        Value::Decimal(d) => Some(decimal_reading(d)),
        _ => None,
    }
}

/// Epoch micros for a datetime-typed value, or a string that parses as an
/// ISO-8601 / SQL timestamp. Returns `None` for anything not datetime-like so
/// ordinary strings keep lexicographic ordering.
pub(super) fn datetime_micros(v: &Value) -> Option<i64> {
    match v {
        Value::NaiveDateTime(dt) | Value::DateTime(dt) => Some(dt.micros),
        Value::String(s) => crate::NdbDateTime::parse(s).map(|dt| dt.micros),
        _ => None,
    }
}

/// The canonical UUID text a string reads as, for a comparison against a
/// typed UUID. A string with a numeric reading reads as no UUID, so a
/// string never has both readings and one bucket holds every equal pair.
pub(super) fn uuid_reading(s: &str) -> Option<String> {
    if parse_numeric_str(s).is_some() {
        return None;
    }
    crate::id_gen::canonical_uuid(s)
}

/// The canonical text of a stored UUID. A UUID that does not parse keeps
/// its text.
fn canonical_uuid_text(u: &str) -> String {
    crate::id_gen::canonical_uuid(u).unwrap_or_else(|| u.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bytes_equal_the_same_bytes_and_share_their_bucket() {
        let a = Value::Bytes(vec![1, 2]);
        assert!(a.eq_coerced(&Value::Bytes(vec![1, 2])));
        assert!(!a.eq_coerced(&Value::Bytes(vec![1, 3])));
        assert!(!a.eq_coerced(&Value::String("\\x0102".into())));
        assert_eq!(
            a.eq_coerced_bucket(),
            Value::Bytes(vec![1, 2]).eq_coerced_bucket()
        );
        assert_eq!(a.sql_order(&Value::Bytes(vec![1, 3])), Some(Ordering::Less));
    }

    #[test]
    fn a_uuid_equals_its_canonical_text_and_shares_its_bucket() {
        let text = "550e8400-e29b-41d4-a716-446655440000";
        let uuid = Value::Uuid(text.into());
        let upper = Value::Uuid(text.to_ascii_uppercase());
        assert!(uuid.eq_coerced(&upper));
        assert!(uuid.eq_coerced(&Value::String(text.into())));
        assert!(Value::String(text.into()).eq_coerced(&upper));
        assert!(!uuid.eq_coerced(&Value::String("other".into())));
        assert_eq!(
            uuid.eq_coerced_bucket(),
            Value::String(text.into()).eq_coerced_bucket()
        );
        assert_eq!(uuid.eq_coerced_bucket(), upper.eq_coerced_bucket());
        assert_eq!(
            uuid.sql_order(&Value::String(text.into())),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn a_decimal_literal_equals_the_float_it_denotes() {
        let d = Value::Decimal(rust_decimal::Decimal::from_str_exact("2.5").expect("decimal"));
        assert!(d.eq_coerced(&Value::Float(2.5)));
        assert!(Value::Float(2.5).eq_coerced(&d));
        assert!(!d.eq_coerced(&Value::Float(2.25)));
        assert_eq!(
            d.sql_order(&Value::Integer(3)),
            Some(std::cmp::Ordering::Less)
        );
    }

    #[test]
    fn eq_coerced_same_type() {
        assert!(Value::Null.eq_coerced(&Value::Null));
        assert!(Value::Bool(true).eq_coerced(&Value::Bool(true)));
        assert!(!Value::Bool(true).eq_coerced(&Value::Bool(false)));
        assert!(Value::Integer(42).eq_coerced(&Value::Integer(42)));
        assert!(Value::Float(2.78).eq_coerced(&Value::Float(2.78)));
        assert!(Value::String("hello".into()).eq_coerced(&Value::String("hello".into())));
    }

    #[test]
    fn eq_coerced_int_float() {
        assert!(Value::Integer(5).eq_coerced(&Value::Float(5.0)));
        assert!(Value::Float(5.0).eq_coerced(&Value::Integer(5)));
        assert!(!Value::Integer(5).eq_coerced(&Value::Float(5.1)));
    }

    #[test]
    fn eq_coerced_string_number() {
        assert!(!Value::String("5".into()).eq_coerced(&Value::Integer(5)));
        assert!(!Value::Integer(5).eq_coerced(&Value::String("5".into())));
        assert!(!Value::String("2.78".into()).eq_coerced(&Value::Float(2.78)));
        assert!(!Value::Float(2.78).eq_coerced(&Value::String("2.78".into())));
        assert!(!Value::String("abc".into()).eq_coerced(&Value::Integer(5)));
        assert!(!Value::Integer(5).eq_coerced(&Value::String("abc".into())));
    }

    /// Every pair `eq_coerced` reports equal shares a bucket, so a join
    /// that probes by bucket and confirms by `eq_coerced` finds every match
    /// a WHERE `=` finds.
    #[test]
    fn equal_values_share_a_bucket() {
        let dec = |s: &str| Value::Decimal(rust_decimal::Decimal::from_str_exact(s).expect("dec"));
        let equal_pairs = [
            (Value::Integer(1), Value::Float(1.0)),
            (Value::Integer(1), dec("1.00")),
            (dec("2.5"), Value::Float(2.5)),
            (Value::Float(0.0), Value::Float(-0.0)),
            (Value::Float(f64::NAN), Value::Float(f64::NAN)),
            (Value::String("abc".into()), Value::String("abc".into())),
            (Value::Bool(true), Value::Bool(true)),
        ];
        for (a, b) in equal_pairs {
            assert!(a.eq_coerced(&b), "{a:?} = {b:?}");
            assert_eq!(
                a.eq_coerced_bucket(),
                b.eq_coerced_bucket(),
                "{a:?} vs {b:?}"
            );
        }
    }

    #[test]
    fn unequal_values_are_told_apart() {
        assert_ne!(
            Value::Integer(1).eq_coerced_bucket(),
            Value::Integer(2).eq_coerced_bucket()
        );
        assert_ne!(
            Value::Bool(true).eq_coerced_bucket(),
            Value::String("true".into()).eq_coerced_bucket()
        );
        assert_ne!(
            Value::Integer(1).eq_coerced_bucket(),
            Value::String("1".into()).eq_coerced_bucket()
        );
        // Different text stays in different text buckets.
        let a = Value::String("1.0".into());
        let b = Value::String("1".into());
        assert_ne!(a.eq_coerced_bucket(), b.eq_coerced_bucket());
        assert!(!a.eq_coerced(&b));
    }

    #[test]
    fn null_and_containers_join_nothing() {
        assert_eq!(Value::Null.eq_coerced_bucket(), None);
        assert_eq!(
            Value::Array(vec![Value::Integer(1), Value::Null]).eq_coerced_bucket(),
            None
        );
        assert_eq!(
            Value::Object(std::collections::HashMap::new()).eq_coerced_bucket(),
            None
        );
    }

    #[test]
    fn eq_coerced_cross_type_false() {
        assert!(!Value::Bool(true).eq_coerced(&Value::Integer(1)));
        assert!(!Value::Null.eq_coerced(&Value::Integer(0)));
        assert!(!Value::Null.eq_coerced(&Value::String("".into())));
    }

    #[test]
    fn cmp_coerced_numeric() {
        use std::cmp::Ordering;
        assert_eq!(
            Value::Integer(5).cmp_coerced(&Value::Integer(10)),
            Ordering::Less
        );
        assert_eq!(
            Value::Integer(10).cmp_coerced(&Value::Float(5.0)),
            Ordering::Greater
        );
        assert_eq!(
            Value::Integer(1).sql_order(&Value::Float(1.0)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            Value::Integer(1).sql_order(&Value::Decimal("1.0".parse().expect("decimal"))),
            Some(Ordering::Equal)
        );
        assert_eq!(
            Value::String("90".into()).sql_order(&Value::Integer(80)),
            None
        );
        assert_eq!(
            Value::Float(2.78).sql_order(&Value::String("2.78".into())),
            None
        );
    }

    #[test]
    fn cmp_coerced_string_fallback() {
        use std::cmp::Ordering;
        assert_eq!(
            Value::String("abc".into()).cmp_coerced(&Value::String("def".into())),
            Ordering::Less
        );
        assert_eq!(
            Value::String("z".into()).cmp_coerced(&Value::String("a".into())),
            Ordering::Greater
        );
    }

    /// Two strings compare as text even when both spell instants, so
    /// `'T'` sorts above `' '`. A typed instant reads the other side's text.
    #[test]
    fn instant_text_reads_as_an_instant_only_against_a_typed_instant() {
        use std::cmp::Ordering;
        let stored = Value::String("2026-07-02T13:00:00.000000Z".into());
        let later = Value::String("2026-07-02 14:00:00".into());
        assert_eq!(stored.sql_order(&later), Some(Ordering::Greater));
        assert!(!stored.eq_coerced(&Value::String("2026-07-02 13:00:00".into())));
        let at = Value::NaiveDateTime(
            crate::NdbDateTime::parse("2026-07-02 13:00:00").expect("instant"),
        );
        assert_eq!(at.sql_order(&later), Some(Ordering::Less));
        assert!(at.eq_coerced(&stored));
        assert!(at.eq_coerced(&Value::String("2026-07-02 13:00:00".into())));
    }

    /// Two strings never read as numbers: `'10' < '9'`, and `'1.0'` is
    /// neither equal to nor ordered as `'1'` numerically.
    #[test]
    fn two_strings_compare_as_text_bytes() {
        use std::cmp::Ordering;
        let ten = Value::String("10".into());
        let nine = Value::String("9".into());
        assert_eq!(ten.sql_order(&nine), Some(Ordering::Less));
        let one_point_zero = Value::String("1.0".into());
        let one = Value::String("1".into());
        assert_eq!(one_point_zero.sql_order(&one), Some(Ordering::Greater));
        assert!(!one_point_zero.eq_coerced(&one));
        assert_eq!(ten.sql_order(&Value::Integer(9)), None);
        assert!(!one.eq_coerced(&Value::Integer(1)));
        assert!(!one.eq_coerced(&Value::Float(1.0)));
    }

    /// A bool compares only with a bool. Text that reads as no number is
    /// incomparable with a number. An object or a set compares with nothing.
    #[test]
    fn cross_kind_pairs_outside_the_readings_are_incomparable() {
        let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
        let unordered = [
            (Value::Bool(true), Value::Integer(1)),
            (Value::Bool(true), Value::String("true".into())),
            (Value::String("abc".into()), Value::Integer(5)),
            (Value::Integer(5), Value::Bytes(vec![5])),
            (Value::Array(vec![Value::Integer(1)]), Value::Integer(1)),
            (
                Value::Object(std::collections::HashMap::new()),
                Value::Object(std::collections::HashMap::new()),
            ),
            (
                Value::Set(vec![Value::Integer(1)]),
                Value::Set(vec![Value::Integer(1)]),
            ),
            (Value::String("x".into()), uuid),
        ];
        for (a, b) in unordered {
            assert_eq!(a.sql_order(&b), None, "{a:?} vs {b:?}");
            assert_eq!(b.sql_order(&a), None, "{b:?} vs {a:?}");
            assert!(!a.eq_coerced(&b), "{a:?} = {b:?}");
        }
    }

    /// Two arrays compare element by element, as in PostgreSQL. A shorter
    /// prefix sorts first. Equal arrays share a bucket, and an array of
    /// numeric text shares the bucket of the equal numbers.
    #[test]
    fn arrays_compare_lexicographically() {
        use std::cmp::Ordering;
        let ints = |items: &[i64]| Value::Array(items.iter().map(|i| Value::Integer(*i)).collect());
        assert!(ints(&[1, 2]).eq_coerced(&ints(&[1, 2])));
        assert_eq!(
            ints(&[1, 2]).sql_order(&ints(&[1, 3])),
            Some(Ordering::Less)
        );
        assert_eq!(
            ints(&[1, 2]).sql_order(&ints(&[1, 2, 0])),
            Some(Ordering::Less)
        );
        assert_eq!(
            ints(&[2]).sql_order(&ints(&[1, 9])),
            Some(Ordering::Greater)
        );
        assert_eq!(ints(&[]).sql_order(&ints(&[])), Some(Ordering::Equal));
        let text = Value::Array(vec![Value::String("1".into()), Value::String("2".into())]);
        assert!(!text.eq_coerced(&ints(&[1, 2])));
        assert_ne!(text.eq_coerced_bucket(), ints(&[1, 2]).eq_coerced_bucket());
        assert_eq!(
            ints(&[1, 2]).eq_coerced_bucket(),
            ints(&[1, 2]).eq_coerced_bucket()
        );
        assert_ne!(
            ints(&[1, 2]).eq_coerced_bucket(),
            ints(&[2, 1]).eq_coerced_bucket()
        );
        let nested = Value::Array(vec![ints(&[1]), ints(&[2])]);
        assert!(nested.eq_coerced(&Value::Array(vec![ints(&[1]), ints(&[2])])));
        assert_eq!(ints(&[1, 2]).sql_order(&Value::Integer(1)), None);
    }

    /// A NULL or incomparable element pair makes the array pair NULL,
    /// unless an earlier element pair already decides the order.
    #[test]
    fn an_undecided_null_element_makes_the_array_pair_null() {
        use std::cmp::Ordering;
        let array = |items: Vec<Value>| Value::Array(items);
        let with_null = array(vec![Value::Integer(1), Value::Null]);
        assert_eq!(with_null.sql_order(&with_null), None);
        assert!(!with_null.eq_coerced(&with_null));
        assert_eq!(
            array(vec![Value::Integer(1), Value::Null])
                .sql_order(&array(vec![Value::Integer(2), Value::Null])),
            Some(Ordering::Less)
        );
        assert_eq!(
            array(vec![Value::Integer(1), Value::Bool(true)])
                .sql_order(&array(vec![Value::Integer(1), Value::Integer(1)])),
            None
        );
        assert_eq!(
            array(vec![Value::Integer(0), Value::Bool(true)])
                .sql_order(&array(vec![Value::Integer(1), Value::Integer(1)])),
            Some(Ordering::Less)
        );
    }

    /// Durations compare by microseconds and share a bucket when equal.
    #[test]
    fn durations_compare_by_micros() {
        use std::cmp::Ordering;
        let micros = |m: i64| Value::Duration(crate::NdbDuration::from_micros(m));
        assert_eq!(micros(5).sql_order(&micros(9)), Some(Ordering::Less));
        assert!(micros(5).eq_coerced(&micros(5)));
        assert_eq!(micros(5).eq_coerced_bucket(), micros(5).eq_coerced_bucket());
        assert_eq!(micros(5).sql_order(&Value::Integer(5)), None);
    }

    /// A string that spells a UUID in any case equals the typed UUID and
    /// shares its bucket.
    #[test]
    fn uuid_text_in_any_case_shares_the_uuid_bucket() {
        let text = "550E8400-E29B-41D4-A716-446655440000";
        let uuid = Value::Uuid(text.to_ascii_lowercase());
        let upper = Value::String(text.into());
        assert!(uuid.eq_coerced(&upper));
        assert_eq!(uuid.eq_coerced_bucket(), upper.eq_coerced_bucket());
    }

    #[test]
    fn cmp_coerced_ordinary_strings_stay_lexicographic() {
        use std::cmp::Ordering;
        // Non-timestamp strings must NOT be datetime-coerced.
        assert_eq!(
            Value::String("apple".into()).cmp_coerced(&Value::String("banana".into())),
            Ordering::Less
        );
        assert_eq!(
            Value::String("zed".into()).cmp_coerced(&Value::String("abc".into())),
            Ordering::Greater
        );
    }

    #[test]
    fn sql_order_orders_instants_against_instants_and_iso_text() {
        use std::cmp::Ordering;
        let earlier = Value::NaiveDateTime(crate::NdbDateTime::from_micros(1_583_402_400_000_000));
        let later = Value::DateTime(crate::NdbDateTime::from_micros(1_583_406_000_000_000));
        assert_eq!(earlier.sql_order(&later), Some(Ordering::Less));
        assert_eq!(
            later.sql_order(&Value::String("2020-03-05 10:00:00".into())),
            Some(Ordering::Greater)
        );
        assert_eq!(
            earlier.sql_order(&Value::String("2020-03-05T10:00:00Z".into())),
            Some(Ordering::Equal)
        );
    }

    /// An integer carries no unit, so it has no order against an instant:
    /// `WHERE at >= 5` over an instant column matches nothing, in both
    /// orientations. The same holds for text against a number.
    #[test]
    fn sql_order_is_none_for_an_unordered_pair() {
        let instant = Value::NaiveDateTime(crate::NdbDateTime::from_micros(1_583_402_400_000_000));
        assert_eq!(instant.sql_order(&Value::Integer(5)), None);
        assert_eq!(Value::Integer(5).sql_order(&instant), None);
        assert_eq!(
            Value::Integer(5).sql_order(&Value::String("abc".into())),
            None
        );
        assert_eq!(Value::Bool(true).sql_order(&Value::Integer(1)), None);
        assert_eq!(Value::Null.sql_order(&Value::Integer(0)), None);
    }

    /// NaN sorts above every number and equals NaN, as in PostgreSQL, so
    /// `WHERE f > 1` matches a NaN row and `WHERE f = 'NaN'` matches it.
    #[test]
    fn nan_orders_above_every_number_and_equals_nan() {
        let nan = Value::Float(f64::NAN);
        assert_eq!(nan.sql_order(&Value::Float(1.0)), Some(Ordering::Greater));
        assert_eq!(
            nan.sql_order(&Value::Float(f64::INFINITY)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            Value::Integer(i64::MAX).sql_order(&nan),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Decimal(rust_decimal::Decimal::MAX).sql_order(&nan),
            Some(Ordering::Less)
        );
        assert_eq!(
            nan.sql_order(&Value::Float(f64::NAN)),
            Some(Ordering::Equal)
        );
        assert_eq!(nan.sql_order(&Value::String("NaN".into())), None);
        assert!(nan.eq_coerced(&Value::Float(f64::NAN)));
        assert!(!nan.eq_coerced(&Value::Float(1.0)));
        let mut values = [
            nan.clone(),
            Value::Integer(3),
            Value::Float(f64::NEG_INFINITY),
            Value::Float(0.5),
        ];
        values.sort_by(Value::cmp_coerced);
        assert_eq!(values[0], Value::Float(f64::NEG_INFINITY));
        assert_eq!(values[1], Value::Float(0.5));
        assert_eq!(values[2], Value::Integer(3));
        assert!(matches!(values[3], Value::Float(f) if f.is_nan()));
    }

    /// Two decimals one hundredth apart past `2^53` collapse to one `f64`.
    /// They compare exactly, as decimals and as decimal text.
    #[test]
    fn decimal_pairs_compare_exactly() {
        let dec = |s: &str| rust_decimal::Decimal::from_str_exact(s).expect("decimal");
        let low = Value::Decimal(dec("12345678901234567.01"));
        let high = Value::Decimal(dec("12345678901234567.02"));
        assert_eq!(low.sql_order(&high), Some(Ordering::Less));
        assert_eq!(high.cmp_coerced(&low), Ordering::Greater);
        assert!(!low.eq_coerced(&high));
        let high_text = Value::String("12345678901234567.02".into());
        assert_eq!(low.sql_order(&high_text), None);
        assert!(!high.eq_coerced(&high_text));
        assert!(!low.eq_coerced(&high_text));
        let half = Value::Decimal(dec("9007199254740993.5"));
        assert_eq!(
            half.sql_order(&Value::Integer(9_007_199_254_740_993)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            Value::Integer(9_007_199_254_740_994).sql_order(&half),
            Some(Ordering::Greater)
        );
    }

    /// An `i64` near the limit compares exactly against a float, with no
    /// rounding of the integer to `f64`.
    #[test]
    fn large_integers_compare_exactly_against_floats() {
        const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
        let max = Value::Integer(i64::MAX);
        assert_eq!(
            max.sql_order(&Value::Float(TWO_POW_63)),
            Some(Ordering::Less)
        );
        assert!(!max.eq_coerced(&Value::Float(TWO_POW_63)));
        assert_eq!(
            Value::Integer(i64::MIN).sql_order(&Value::Float(-TWO_POW_63)),
            Some(Ordering::Equal)
        );
        assert!(Value::Integer(i64::MIN).eq_coerced(&Value::Float(-TWO_POW_63)));
        let above = Value::Integer(9_007_199_254_740_993);
        let float = Value::Float(9_007_199_254_740_992.0);
        assert_eq!(above.sql_order(&float), Some(Ordering::Greater));
        assert_eq!(float.sql_order(&above), Some(Ordering::Less));
        assert!(!above.eq_coerced(&float));
        assert!(!float.eq_coerced(&above));
        assert_eq!(
            Value::Integer(i64::MAX - 1).sql_order(&Value::Integer(i64::MAX)),
            Some(Ordering::Less)
        );
        assert_eq!(
            Value::Integer(i64::MIN).sql_order(&Value::Float(f64::NEG_INFINITY)),
            Some(Ordering::Greater)
        );
        assert!(
            !Value::String("9007199254740993".into())
                .eq_coerced(&Value::Integer(9_007_199_254_740_992))
        );
    }

    /// The sort order places an unordered pair as `Equal` so a stable sort
    /// keeps its input order; an ordered pair sorts as the predicate orders
    /// it.
    #[test]
    fn cmp_coerced_places_an_unordered_pair_as_equal_for_sorting() {
        use std::cmp::Ordering;
        let instant = Value::NaiveDateTime(crate::NdbDateTime::from_micros(1_583_402_400_000_000));
        assert_eq!(instant.cmp_coerced(&Value::Integer(5)), Ordering::Equal);
        assert_eq!(
            Value::Integer(5).cmp_coerced(&Value::Integer(7)),
            Ordering::Less
        );
    }

    #[test]
    fn eq_coerced_symmetry() {
        let cases = [
            (Value::Integer(42), Value::String("42".into())),
            (Value::Float(2.78), Value::String("2.78".into())),
            (Value::Integer(5), Value::Float(5.0)),
        ];
        for (a, b) in &cases {
            assert_eq!(
                a.eq_coerced(b),
                b.eq_coerced(a),
                "symmetry violated for {a:?} vs {b:?}"
            );
        }
    }
}
