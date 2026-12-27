// SPDX-License-Identifier: Apache-2.0

//! Variable-arity ND coordinate.
//!
//! A `Coord` is one cell address: a tuple of per-dimension scalars.
//! Arity must match the schema's `dims.len()` — checked at
//! [`crate::schema::validation`] time, not constructed here.
//!
//! Each component is one of [`CoordValue`]'s typed variants so
//! Hilbert/Z-order encoders can dispatch by `DimType` without
//! re-parsing.

use serde::{Deserialize, Serialize};

/// One per-dimension scalar.
///
/// Variants mirror [`crate::schema::DimType`]: every dim type has
/// exactly one coordinate variant. Strings are owned to keep `Coord`
/// `'static`-friendly for buffering in memtables.
#[derive(
    Debug,
    Clone,
    PartialEq,
    PartialOrd,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum CoordValue {
    Int64(i64),
    Float64(f64),
    /// Wall-clock milliseconds since epoch.
    TimestampMs(i64),
    String(String),
}

impl CoordValue {
    /// Canonical IEEE 754 bit pattern for `Float64` coordinate hashing and
    /// key encoding, folding `-0.0` to `+0.0` so `Hash` agrees with `PartialEq`.
    pub(crate) fn canonical_f64_bits(v: f64) -> u64 {
        if v == 0.0 {
            0.0_f64.to_bits()
        } else {
            v.to_bits()
        }
    }

    /// Total order across coordinate values. `Float64` compares via
    /// [`nodedb_types::numeric_cmp::cmp_f64`] so NaN sorts last and never
    /// violates total-order sort invariants.
    pub fn cmp_total(&self, other: &Self) -> std::cmp::Ordering {
        let rank = |v: &Self| match v {
            Self::Int64(_) => 0u8,
            Self::Float64(_) => 1,
            Self::TimestampMs(_) => 2,
            Self::String(_) => 3,
        };
        match (self, other) {
            (Self::Int64(a), Self::Int64(b)) | (Self::TimestampMs(a), Self::TimestampMs(b)) => {
                a.cmp(b)
            }
            (Self::Float64(a), Self::Float64(b)) => nodedb_types::numeric_cmp::cmp_f64(*a, *b),
            (Self::String(a), Self::String(b)) => a.cmp(b),
            _ => rank(self).cmp(&rank(other)),
        }
    }
}

impl Eq for CoordValue {}

impl std::hash::Hash for CoordValue {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        std::mem::discriminant(self).hash(state);
        match self {
            CoordValue::Int64(v) | CoordValue::TimestampMs(v) => v.hash(state),
            CoordValue::Float64(v) => Self::canonical_f64_bits(*v).hash(state),
            CoordValue::String(v) => v.hash(state),
        }
    }
}

/// Variable-arity coordinate tuple.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Hash,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct Coord {
    components: Vec<CoordValue>,
}

impl Coord {
    pub fn new(components: Vec<CoordValue>) -> Self {
        Self { components }
    }

    pub fn arity(&self) -> usize {
        self.components.len()
    }

    pub fn components(&self) -> &[CoordValue] {
        &self.components
    }

    pub fn into_components(self) -> Vec<CoordValue> {
        self.components
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn coord_arity_reports_component_count() {
        let c = Coord::new(vec![
            CoordValue::Int64(7),
            CoordValue::Int64(42),
            CoordValue::String("ALT".into()),
        ]);
        assert_eq!(c.arity(), 3);
    }

    #[test]
    fn coord_value_equality_handles_floats() {
        let a = CoordValue::Float64(1.5);
        let b = CoordValue::Float64(1.5);
        assert_eq!(a, b);
    }

    #[test]
    fn coord_value_cmp_total_orders_nan_last() {
        let mut vals = [
            CoordValue::Float64(f64::NAN),
            CoordValue::Float64(2.0),
            CoordValue::Float64(-1.0),
            CoordValue::Float64(f64::NAN),
        ];
        vals.sort_by(CoordValue::cmp_total);
        assert_eq!(vals[0], CoordValue::Float64(-1.0));
        assert_eq!(vals[1], CoordValue::Float64(2.0));
        assert!(matches!(vals[2], CoordValue::Float64(v) if v.is_nan()));
        assert!(matches!(vals[3], CoordValue::Float64(v) if v.is_nan()));
    }

    #[test]
    fn coord_value_hash_matches_eq_for_signed_zero() {
        use std::collections::HashSet;
        use std::collections::hash_map::DefaultHasher;
        use std::hash::{Hash, Hasher};

        let neg = CoordValue::Float64(-0.0);
        let pos = CoordValue::Float64(0.0);
        assert_eq!(neg, pos);

        let hash_of = |v: &CoordValue| {
            let mut h = DefaultHasher::new();
            v.hash(&mut h);
            h.finish()
        };
        assert_eq!(hash_of(&neg), hash_of(&pos));

        let mut set = HashSet::new();
        set.insert(neg);
        assert!(set.contains(&pos));
    }
}
