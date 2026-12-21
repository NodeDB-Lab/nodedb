// SPDX-License-Identifier: BUSL-1.1

//! `CONTAINS` / `INTERSECTS` lowering.
//!
//! A set that lives on the session (`$auth.roles`, `$auth.scope_status(..)`)
//! is decided at plan time and lowers to `match_all` or the deny filter. A
//! set that lives on the document lowers to an `array_contains` /
//! `array_overlap` filter the Data Plane evaluates per row. A combination with no set on either
//! side, or a document set on both sides, has no `ScanFilter` form and
//! denies.

use super::filters::{compare_filter, verdict_filter};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::predicate::PredicateValue;

/// Where one operand of a set predicate resolves.
enum Operand<'a> {
    /// A document field, evaluated per row by the Data Plane.
    Doc(&'a str),
    /// A session value, resolved at plan time.
    Session(&'a PredicateValue),
    /// A constant.
    Constant(&'a PredicateValue),
}

fn classify(value: &PredicateValue) -> Operand<'_> {
    match value {
        PredicateValue::Field(name) => Operand::Doc(name),
        PredicateValue::AuthRef(_) | PredicateValue::AuthFunc { .. } => Operand::Session(value),
        PredicateValue::Literal(_) | PredicateValue::Instant { .. } => Operand::Constant(value),
    }
}

/// `set CONTAINS element`.
pub(super) fn substitute_contains(
    set: &PredicateValue,
    element: &PredicateValue,
    auth: &AuthContext,
) -> Option<Vec<ScanFilter>> {
    match (classify(set), classify(element)) {
        // `$auth.roles CONTAINS 'admin'`: decided at plan time.
        (Operand::Session(set), Operand::Constant(element)) => {
            let members = set.resolve(auth)?;
            let needle = element.resolve(auth)?;
            let passes = members.as_array()?.contains(&needle);
            Some(vec![verdict_filter(passes)])
        }
        // `doc_field CONTAINS <session value | constant>`: per row. The
        // document side is an array, so this is `array_contains`
        // (membership), not `contains` (substring).
        (Operand::Doc(field), Operand::Session(element) | Operand::Constant(element)) => {
            let needle = element.resolve_scan_value(auth)?;
            Some(vec![compare_filter(field, FilterOp::ArrayContains, needle)])
        }
        // `$auth.org_ids CONTAINS doc_field` / `$auth.roles CONTAINS doc_field`:
        // session array set checked against the document scalar per row.
        (Operand::Session(set), Operand::Doc(field)) => {
            let members = set.resolve_scan_value(auth)?;
            if !matches!(members, nodedb_types::Value::Array(_)) {
                return None;
            }
            Some(vec![compare_filter(field, FilterOp::In, members)])
        }
        (Operand::Session(_), Operand::Session(_))
        | (Operand::Doc(_), Operand::Doc(_))
        | (Operand::Constant(_), _) => None,
    }
}

/// `left INTERSECTS right`.
pub(super) fn substitute_intersects(
    left: &PredicateValue,
    right: &PredicateValue,
    auth: &AuthContext,
) -> Option<Vec<ScanFilter>> {
    match (classify(left), classify(right)) {
        // `doc_field INTERSECTS $auth.groups`, either orientation: per row.
        (Operand::Doc(field), Operand::Session(other))
        | (Operand::Session(other), Operand::Doc(field)) => {
            let members = other.resolve_scan_value(auth)?;
            Some(vec![compare_filter(field, FilterOp::ArrayOverlap, members)])
        }
        // `$auth.groups INTERSECTS $auth.allowed`: decided at plan time.
        (Operand::Session(left), Operand::Session(right)) => {
            let left = left.resolve(auth)?;
            let right = right.resolve(auth)?;
            let passes = match (left.as_array(), right.as_array()) {
                (Some(l), Some(r)) => l.iter().any(|v| r.contains(v)),
                (None, _) | (_, None) => false,
            };
            Some(vec![verdict_filter(passes)])
        }
        (Operand::Doc(_), Operand::Doc(_) | Operand::Constant(_))
        | (Operand::Session(_), Operand::Constant(_))
        | (Operand::Constant(_), _) => None,
    }
}

#[cfg(test)]
#[path = "sets_tests.rs"]
mod tests;
