// SPDX-License-Identifier: Apache-2.0

//! SQL three-valued logic (`Truth`) and context collapse rules (`Edge`).
//!
//! Every SQL predicate evaluator computes in [`Truth`] using Kleene's strong
//! three-valued logic and collapses to a `bool` at the context boundary via
//! [`Edge::admits`]. `MetadataFilter` (`crate::metadata_filter`) and raw key
//! equality (`Value::eq_coerced`, `crate::value_ops::coerced_eq`) keep their
//! own two-valued semantics and must not depend on this module.

use std::cmp::Ordering;

use nodedb_types::Value;

/// Kleene three-valued truth for SQL predicate evaluation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Truth {
    True,
    False,
    Unknown,
}

impl Truth {
    /// Kleene strong three-valued conjunction (`AND`).
    pub const fn and(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::False, _) | (_, Self::False) => Self::False,
            (Self::True, Self::True) => Self::True,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
        }
    }

    /// Kleene strong three-valued disjunction (`OR`).
    pub const fn or(self, rhs: Self) -> Self {
        match (self, rhs) {
            (Self::True, _) | (_, Self::True) => Self::True,
            (Self::False, Self::False) => Self::False,
            (Self::Unknown, _) | (_, Self::Unknown) => Self::Unknown,
        }
    }

    /// Kleene three-valued negation (`NOT`).
    pub const fn not(self) -> Self {
        match self {
            Self::True => Self::False,
            Self::False => Self::True,
            Self::Unknown => Self::Unknown,
        }
    }

    /// Convert a two-valued boolean into [`Truth`].
    pub const fn from_bool(b: bool) -> Self {
        if b { Self::True } else { Self::False }
    }

    /// Convert an optional boolean (`None` = NULL/incomparable) into [`Truth`].
    pub const fn from_option_bool(opt: Option<bool>) -> Self {
        match opt {
            Some(true) => Self::True,
            Some(false) => Self::False,
            None => Self::Unknown,
        }
    }

    /// Convert to a runtime SQL [`Value`] (`Bool` or `Null`).
    pub const fn to_value(self) -> Value {
        match self {
            Self::True => Value::Bool(true),
            Self::False => Value::Bool(false),
            Self::Unknown => Value::Null,
        }
    }

    /// Convert a strict boolean/null runtime [`Value`] to [`Truth`].
    ///
    /// Returns `None` for non-boolean, non-null values.
    pub const fn from_value(v: &Value) -> Option<Self> {
        match v {
            Value::Bool(b) => Some(Self::from_bool(*b)),
            Value::Null => Some(Self::Unknown),
            _ => None,
        }
    }

    /// Convert any runtime [`Value`] using SQL condition truthiness.
    ///
    /// `Null` maps to [`Truth::Unknown`]; all non-null values map via
    /// [`crate::value_ops::is_truthy`].
    pub fn from_truthy(v: &Value) -> Self {
        if v.is_null() {
            Self::Unknown
        } else {
            Self::from_bool(crate::value_ops::is_truthy(v))
        }
    }
}

/// Call-site boundary where a three-valued [`Truth`] collapses to a boolean.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Edge {
    Filter,
    Policy,
    Check,
    TransitionCheck,
    PartialIndex,
    TriggerWhen,
    CaseWhen,
    RecursiveWhere,
    ProceduralIf,
}

impl Edge {
    /// Collapse `truth` into `bool` according to the SQL rule of this edge.
    ///
    /// Constraint edges (`Check`, `TransitionCheck`) admit both `True` and
    /// `Unknown`. All selection/guard/branch edges admit only `True`.
    pub const fn admits(self, truth: Truth) -> bool {
        match self {
            Self::Check | Self::TransitionCheck => {
                matches!(truth, Truth::True | Truth::Unknown)
            }
            Self::Filter
            | Self::Policy
            | Self::PartialIndex
            | Self::TriggerWhen
            | Self::CaseWhen
            | Self::RecursiveWhere
            | Self::ProceduralIf => matches!(truth, Truth::True),
        }
    }
}

/// SQL ordering of two values, returning `None` when either operand is `Null`
/// or the pair is incomparable under [`Value::sql_order`].
pub fn sql_cmp(lhs: &Value, rhs: &Value) -> Option<Ordering> {
    if lhs.is_null() || rhs.is_null() {
        None
    } else {
        lhs.sql_order(rhs)
    }
}

/// SQL `lhs = rhs` under three-valued logic.
pub fn sql_eq(lhs: &Value, rhs: &Value) -> Truth {
    match sql_cmp(lhs, rhs) {
        Some(Ordering::Equal) => Truth::True,
        Some(_) => Truth::False,
        None => Truth::Unknown,
    }
}

/// SQL `lhs <> rhs` (`sql_eq(lhs, rhs).not()`) under three-valued logic.
pub fn sql_ne(lhs: &Value, rhs: &Value) -> Truth {
    sql_eq(lhs, rhs).not()
}

/// SQL `lhs < rhs` under three-valued logic.
pub fn sql_lt(lhs: &Value, rhs: &Value) -> Truth {
    match sql_cmp(lhs, rhs) {
        Some(Ordering::Less) => Truth::True,
        Some(_) => Truth::False,
        None => Truth::Unknown,
    }
}

/// SQL `lhs <= rhs` under three-valued logic.
pub fn sql_lte(lhs: &Value, rhs: &Value) -> Truth {
    match sql_cmp(lhs, rhs) {
        Some(Ordering::Less | Ordering::Equal) => Truth::True,
        Some(Ordering::Greater) => Truth::False,
        None => Truth::Unknown,
    }
}

/// SQL `lhs > rhs` under three-valued logic.
pub fn sql_gt(lhs: &Value, rhs: &Value) -> Truth {
    match sql_cmp(lhs, rhs) {
        Some(Ordering::Greater) => Truth::True,
        Some(_) => Truth::False,
        None => Truth::Unknown,
    }
}

/// SQL `lhs >= rhs` under three-valued logic.
pub fn sql_gte(lhs: &Value, rhs: &Value) -> Truth {
    match sql_cmp(lhs, rhs) {
        Some(Ordering::Greater | Ordering::Equal) => Truth::True,
        Some(Ordering::Less) => Truth::False,
        None => Truth::Unknown,
    }
}

/// SQL `lhs IN (list...)` under three-valued logic.
///
/// An empty list evaluates to `Truth::False` even when `lhs` is `Value::Null`.
/// If `lhs` matches an element, returns `Truth::True`. If no element matches
/// and either `lhs` or any element yields `Truth::Unknown`, returns
/// `Truth::Unknown`. Otherwise returns `Truth::False`.
pub fn sql_in(lhs: &Value, list: &[Value]) -> Truth {
    sql_in_iter(lhs, list.iter())
}

/// Streaming variant of [`sql_in`] for zero-allocation value iterators.
pub fn sql_in_iter<'a, I>(lhs: &Value, list: I) -> Truth
where
    I: IntoIterator<Item = &'a Value>,
{
    let mut saw_unknown = false;
    let lhs_null = lhs.is_null();
    for elem in list {
        if lhs_null {
            saw_unknown = true;
            continue;
        }
        match sql_eq(lhs, elem) {
            Truth::True => return Truth::True,
            Truth::False => {}
            Truth::Unknown => saw_unknown = true,
        }
    }
    if saw_unknown {
        Truth::Unknown
    } else {
        Truth::False
    }
}

/// SQL `lhs NOT IN (list...)` (`sql_in(lhs, list).not()`) under three-valued
/// logic.
pub fn sql_not_in(lhs: &Value, list: &[Value]) -> Truth {
    sql_in(lhs, list).not()
}

/// Streaming variant of [`sql_not_in`] for zero-allocation value iterators.
pub fn sql_not_in_iter<'a, I>(lhs: &Value, list: I) -> Truth
where
    I: IntoIterator<Item = &'a Value>,
{
    sql_in_iter(lhs, list).not()
}

#[cfg(test)]
mod tests {
    use super::*;

    const ALL_TRUTHS: [Truth; 3] = [Truth::True, Truth::False, Truth::Unknown];

    #[test]
    fn kleene_truth_tables() {
        use Truth::{False as F, True as T, Unknown as U};
        let expected_and = [
            // T,   F, U
            [T, F, U], // T
            [F, F, F], // F
            [U, F, U], // U
        ];
        let expected_or = [
            // T,   F, U
            [T, T, T], // T
            [T, F, U], // F
            [T, U, U], // U
        ];
        let expected_not = [F, T, U];

        for (i, &a) in ALL_TRUTHS.iter().enumerate() {
            assert_eq!(a.not(), expected_not[i], "not({a:?})");
            for (j, &b) in ALL_TRUTHS.iter().enumerate() {
                assert_eq!(a.and(b), expected_and[i][j], "{a:?} AND {b:?}");
                assert_eq!(a.or(b), expected_or[i][j], "{a:?} OR {b:?}");
            }
        }
    }

    #[test]
    fn conversions_and_edge_collapse() {
        assert_eq!(Truth::from_bool(true), Truth::True);
        assert_eq!(Truth::from_bool(false), Truth::False);
        assert_eq!(Truth::from_option_bool(Some(true)), Truth::True);
        assert_eq!(Truth::from_option_bool(Some(false)), Truth::False);
        assert_eq!(Truth::from_option_bool(None), Truth::Unknown);

        assert_eq!(Truth::True.to_value(), Value::Bool(true));
        assert_eq!(Truth::False.to_value(), Value::Bool(false));
        assert_eq!(Truth::Unknown.to_value(), Value::Null);

        assert_eq!(Truth::from_value(&Value::Bool(true)), Some(Truth::True));
        assert_eq!(Truth::from_value(&Value::Bool(false)), Some(Truth::False));
        assert_eq!(Truth::from_value(&Value::Null), Some(Truth::Unknown));
        assert_eq!(Truth::from_value(&Value::Integer(1)), None);
        assert_eq!(Truth::from_value(&Value::String("true".into())), None);

        assert_eq!(Truth::from_truthy(&Value::Null), Truth::Unknown);
        assert_eq!(Truth::from_truthy(&Value::Integer(1)), Truth::True);
        assert_eq!(Truth::from_truthy(&Value::Integer(0)), Truth::False);

        for edge in [Edge::Check, Edge::TransitionCheck] {
            assert!(edge.admits(Truth::True), "{edge:?}");
            assert!(!edge.admits(Truth::False), "{edge:?}");
            assert!(edge.admits(Truth::Unknown), "{edge:?}");
        }
        for edge in [
            Edge::Filter,
            Edge::Policy,
            Edge::PartialIndex,
            Edge::TriggerWhen,
            Edge::CaseWhen,
            Edge::RecursiveWhere,
            Edge::ProceduralIf,
        ] {
            assert!(edge.admits(Truth::True), "{edge:?}");
            assert!(!edge.admits(Truth::False), "{edge:?}");
            assert!(!edge.admits(Truth::Unknown), "{edge:?}");
        }
    }

    #[test]
    fn sql_comparisons_and_in_semantics() {
        use Truth::{False, True, Unknown};

        assert_eq!(sql_cmp(&Value::Null, &Value::Null), None);
        assert_eq!(sql_cmp(&Value::Integer(1), &Value::Null), None);
        assert_eq!(sql_cmp(&Value::Null, &Value::Integer(1)), None);
        assert_eq!(
            sql_cmp(&Value::Integer(1), &Value::Integer(2)),
            Some(Ordering::Less)
        );

        assert_eq!(sql_eq(&Value::Null, &Value::Null), Unknown);
        assert_eq!(sql_ne(&Value::Null, &Value::Null), Unknown);
        assert_eq!(sql_lt(&Value::Integer(1), &Value::Null), Unknown);
        assert_eq!(sql_lte(&Value::Null, &Value::Integer(1)), Unknown);
        assert_eq!(sql_gt(&Value::Integer(1), &Value::Null), Unknown);
        assert_eq!(sql_gte(&Value::Null, &Value::Integer(1)), Unknown);

        assert_eq!(sql_eq(&Value::Integer(5), &Value::Float(5.0)), True);
        assert_eq!(sql_ne(&Value::Integer(5), &Value::Float(5.0)), False);
        assert_eq!(
            sql_eq(&Value::Integer(5), &Value::String("5".into())),
            Unknown
        );
        assert_eq!(
            sql_ne(&Value::Integer(5), &Value::String("5".into())),
            Unknown
        );
        assert_eq!(sql_lt(&Value::Integer(4), &Value::Integer(5)), True);
        assert_eq!(sql_lte(&Value::Integer(5), &Value::Integer(5)), True);
        assert_eq!(sql_gt(&Value::Integer(6), &Value::Integer(5)), True);
        assert_eq!(sql_gte(&Value::Integer(5), &Value::Integer(6)), False);

        // Incomparable types evaluate to Unknown, even for `<>`.
        assert_eq!(
            sql_eq(&Value::String("abc".into()), &Value::Integer(5)),
            Unknown
        );
        assert_eq!(
            sql_ne(&Value::String("abc".into()), &Value::Integer(5)),
            Unknown
        );

        // IN / NOT IN edge cases.
        let one_and_null = vec![Value::Integer(1), Value::Null];
        assert_eq!(sql_in(&Value::Integer(1), &one_and_null), True);
        assert_eq!(sql_not_in(&Value::Integer(1), &one_and_null), False);
        assert_eq!(sql_in(&Value::Integer(2), &one_and_null), Unknown);
        assert_eq!(sql_not_in(&Value::Integer(2), &one_and_null), Unknown);
        assert_eq!(sql_in(&Value::Null, &one_and_null), Unknown);
        assert_eq!(sql_not_in(&Value::Null, &one_and_null), Unknown);

        // Empty list: always False for IN, True for NOT IN — even for Null LHS.
        assert_eq!(sql_in(&Value::Null, &[]), False);
        assert_eq!(sql_not_in(&Value::Null, &[]), True);
        assert_eq!(sql_in(&Value::Integer(1), &[]), False);
        assert_eq!(sql_not_in(&Value::Integer(1), &[]), True);
    }

    /// Pinning invariant: key-equality helpers preserve their contracts and do
    /// not drift to three-valued `sql_eq`.
    #[test]
    fn pinning_eq_coerced_contracts_preserved() {
        assert!(Value::Null.eq_coerced(&Value::Null));
        assert!(!crate::value_ops::coerced_eq(&Value::Null, &Value::Null));
        assert_eq!(sql_eq(&Value::Null, &Value::Null), Truth::Unknown);
    }
}
