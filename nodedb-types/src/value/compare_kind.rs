// SPDX-License-Identifier: Apache-2.0

//! The kinds [`Value::sql_order`] compares, and the equality buckets a join
//! files a value under.
//!
//! A join and a `NOT IN` need two facts about a pair without comparing it:
//! - whether the pair can be equal, through a shared bucket;
//! - whether the pair compares at all, through its kinds.
//!
//! Both read a string through the readings `sql_order` uses, so the three
//! cannot drift.

use super::coerce::{EqCoercedBucket, datetime_micros, numeric_reading, uuid_reading};
use super::core::Value;

/// A typed kind `sql_order` orders against itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum TypedKind {
    /// An integer, a float or a decimal.
    Number,
    Bool,
    Bytes,
    Ulid,
    Duration,
    Uuid,
    /// A UTC or a naive instant.
    Instant,
}

impl TypedKind {
    /// Every typed kind, in [`Self::index`] order.
    pub const ALL: [TypedKind; 7] = [
        TypedKind::Number,
        TypedKind::Bool,
        TypedKind::Bytes,
        TypedKind::Ulid,
        TypedKind::Duration,
        TypedKind::Uuid,
        TypedKind::Instant,
    ];

    /// The position of the kind in [`Self::ALL`].
    pub fn index(self) -> usize {
        match self {
            TypedKind::Number => 0,
            TypedKind::Bool => 1,
            TypedKind::Bytes => 2,
            TypedKind::Ulid => 3,
            TypedKind::Duration => 4,
            TypedKind::Uuid => 5,
            TypedKind::Instant => 6,
        }
    }
}

/// The text readings of a string: the typed kinds `sql_order` reads it as.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct TextReadings {
    pub number: bool,
    pub instant: bool,
    pub uuid: bool,
}

impl TextReadings {
    /// Whether the text reads as `kind`. Only a number, an instant and a
    /// UUID read from text.
    pub fn reads(self, kind: TypedKind) -> bool {
        match kind {
            TypedKind::Number => self.number,
            TypedKind::Instant => self.instant,
            TypedKind::Uuid => self.uuid,
            TypedKind::Bool | TypedKind::Bytes | TypedKind::Ulid | TypedKind::Duration => false,
        }
    }
}

/// What a non-NULL value is to `sql_order`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum CompareKind {
    Typed(TypedKind),
    /// A string. It compares with every string, and with a typed value of
    /// each kind it reads as.
    Text(TextReadings),
    /// An array: it compares with an array element by element.
    Array,
    /// An ND cell: it compares with a cell element by element.
    Cell,
    /// An object, set, range, record, vector, geometry or regex. It
    /// compares with nothing.
    Unordered,
}

/// Whether a pair of kinds has an order under `sql_order`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Comparability {
    /// Every pair of these kinds has an order.
    Always,
    /// No pair of these kinds has an order.
    Never,
    /// The order depends on the elements: two arrays, or two cells.
    ByContent,
}

impl CompareKind {
    /// The kind of `value`. `None` for NULL.
    pub fn of(value: &Value) -> Option<Self> {
        Some(match value {
            Value::Null => return None,
            Value::Integer(_) | Value::Float(_) | Value::Decimal(_) => {
                CompareKind::Typed(TypedKind::Number)
            }
            Value::Bool(_) => CompareKind::Typed(TypedKind::Bool),
            Value::Bytes(_) => CompareKind::Typed(TypedKind::Bytes),
            Value::Ulid(_) => CompareKind::Typed(TypedKind::Ulid),
            Value::Duration(_) => CompareKind::Typed(TypedKind::Duration),
            Value::Uuid(_) => CompareKind::Typed(TypedKind::Uuid),
            Value::DateTime(_) | Value::NaiveDateTime(_) => CompareKind::Typed(TypedKind::Instant),
            Value::String(s) => CompareKind::Text(TextReadings {
                number: numeric_reading(value).is_some(),
                instant: datetime_micros(value).is_some(),
                uuid: uuid_reading(s).is_some(),
            }),
            Value::Array(_) => CompareKind::Array,
            Value::ArrayCell(_) => CompareKind::Cell,
            Value::Object(_)
            | Value::Set(_)
            | Value::Range { .. }
            | Value::Record { .. }
            | Value::Vector(_)
            | Value::Geometry(_)
            | Value::Regex(_) => CompareKind::Unordered,
        })
    }

    /// Whether a value of this kind and one of `other` have an order.
    pub fn comparability(self, other: CompareKind) -> Comparability {
        match (self, other) {
            (CompareKind::Text(_), CompareKind::Text(_)) => Comparability::Always,
            (CompareKind::Text(readings), CompareKind::Typed(kind))
            | (CompareKind::Typed(kind), CompareKind::Text(readings)) => {
                if readings.reads(kind) {
                    Comparability::Always
                } else {
                    Comparability::Never
                }
            }
            (CompareKind::Typed(a), CompareKind::Typed(b)) => {
                if a == b {
                    Comparability::Always
                } else {
                    Comparability::Never
                }
            }
            (CompareKind::Array, CompareKind::Array) | (CompareKind::Cell, CompareKind::Cell) => {
                Comparability::ByContent
            }
            (
                CompareKind::Typed(_)
                | CompareKind::Text(_)
                | CompareKind::Array
                | CompareKind::Cell
                | CompareKind::Unordered,
                _,
            ) => Comparability::Never,
        }
    }
}

impl Value {
    /// Every equality bucket of this value. Two values `sql_order` reports
    /// equal share at least one bucket.
    ///
    /// - A string with a reading files under each reading: a number, an
    ///   instant, a UUID. Two equal strings have equal bytes, so they share
    ///   every reading. A string with no reading files under its text.
    /// - Every other value files under its one [`Value::eq_coerced_bucket`].
    /// - NULL, and a value that equals nothing, file under none.
    ///
    /// A string has at most 3 buckets. The readings are disjoint: a numeric
    /// string reads as no UUID, and an instant's date text reads as no
    /// number. So a string has one bucket in practice.
    pub fn eq_coerced_buckets(&self) -> Vec<EqCoercedBucket> {
        let mut buckets = Vec::new();
        self.push_eq_coerced_buckets(&mut buckets);
        buckets
    }

    /// Append every equality bucket of this value to `out`, in the order of
    /// [`Self::eq_coerced_buckets`]. A caller that reads many values reuses
    /// one buffer.
    pub fn push_eq_coerced_buckets(&self, out: &mut Vec<EqCoercedBucket>) {
        let Value::String(s) = self else {
            out.extend(self.eq_coerced_bucket());
            return;
        };
        let start = out.len();
        if let Some(n) = numeric_reading(self) {
            out.push(EqCoercedBucket::Number(
                crate::numeric_cmp::numeric_bucket_bits(n),
            ));
        }
        if let Some(micros) = datetime_micros(self) {
            out.push(EqCoercedBucket::Instant(micros));
        }
        if let Some(uuid) = uuid_reading(s) {
            out.push(EqCoercedBucket::Text(uuid));
        }
        if out.len() == start {
            out.push(EqCoercedBucket::Text(s.clone()));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::cmp::Ordering;

    use super::*;
    use crate::NdbDateTime;

    fn samples() -> Vec<Value> {
        vec![
            Value::Integer(5),
            Value::Float(5.0),
            Value::Decimal("5.0".parse().expect("decimal")),
            Value::String("5".into()),
            Value::String("5.0".into()),
            Value::String("abc".into()),
            Value::String("2020-03-05".into()),
            Value::String("550e8400-e29b-41d4-a716-446655440000".into()),
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            Value::DateTime(NdbDateTime::from_micros(1_583_366_400_000_000)),
            Value::Bool(true),
            Value::Bytes(vec![1]),
            Value::Array(vec![Value::Integer(5)]),
            Value::Array(vec![Value::String("5".into())]),
            Value::Object(Default::default()),
        ]
    }

    /// `Always` pairs have an order, `Never` pairs have none, and equal
    /// pairs share a bucket.
    #[test]
    fn kinds_and_buckets_agree_with_sql_order() {
        let values = samples();
        for a in &values {
            for b in &values {
                let (Some(ka), Some(kb)) = (CompareKind::of(a), CompareKind::of(b)) else {
                    continue;
                };
                let order = a.sql_order(b);
                match ka.comparability(kb) {
                    Comparability::Always => assert!(order.is_some(), "{a:?} {b:?}"),
                    Comparability::Never => assert!(order.is_none(), "{a:?} {b:?}"),
                    Comparability::ByContent => {}
                }
                if order == Some(Ordering::Equal) {
                    let shared = a
                        .eq_coerced_buckets()
                        .iter()
                        .any(|bucket| b.eq_coerced_buckets().contains(bucket));
                    assert!(shared, "{a:?} = {b:?} shares no bucket");
                }
            }
        }
    }

    #[test]
    fn a_string_files_under_its_reading_or_its_text() {
        assert_eq!(
            Value::String("5".into()).eq_coerced_buckets(),
            Value::Integer(5).eq_coerced_buckets()
        );
        assert_eq!(
            Value::String("abc".into()).eq_coerced_buckets(),
            vec![EqCoercedBucket::Text("abc".into())]
        );
        assert!(Value::Null.eq_coerced_buckets().is_empty());
        assert_eq!(
            CompareKind::of(&Value::String("5".into())),
            Some(CompareKind::Text(TextReadings {
                number: true,
                instant: false,
                uuid: false
            }))
        );
    }
}
