// SPDX-License-Identifier: BUSL-1.1

//! `$auth.*` substitution over a predicate tree and policy combination.

use nodedb_query::Edge;

use super::filters::{compare_filter, deny_filter, match_all_filter, verdict_filter};
use super::sets::{substitute_contains, substitute_intersects};
use super::verdict::compare_values;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::control::security::auth_context::AuthContext;
use crate::control::security::predicate::{CompareOp, PolicyMode, PredicateValue, RlsPredicate};

/// Substitute `$auth.*` references in a predicate tree and produce
/// concrete `ScanFilter` values for the Data Plane.
///
/// This is the core plan-time substitution. After this, the resulting
/// `ScanFilter` contains only literal values and field references — no
/// session variables. The Data Plane evaluates these without any auth
/// awareness.
///
/// Returns `None` if any required `$auth` reference cannot be resolved
/// (e.g., `$auth.org_id` when no org context). This causes the predicate
/// to evaluate as **deny** (fail-closed).
pub fn substitute_to_scan_filters(
    predicate: &RlsPredicate,
    auth: &AuthContext,
) -> Option<Vec<ScanFilter>> {
    match predicate {
        RlsPredicate::AlwaysTrue => Some(vec![match_all_filter()]),
        RlsPredicate::AlwaysFalse => Some(vec![deny_filter()]),

        RlsPredicate::Compare { field, op, value } => {
            // Field-to-field comparison is not expressible as a `ScanFilter`.
            if matches!(value, PredicateValue::Field(_)) {
                return None;
            }
            let resolved = value.resolve_scan_value(auth)?;
            Some(vec![compare_filter(field, op.as_filter_op(), resolved)])
        }

        RlsPredicate::Contains { set, element } => substitute_contains(set, element, auth),

        RlsPredicate::Intersects { left, right } => substitute_intersects(left, right, auth),

        RlsPredicate::CompareValues { left, op, right } => compare_values(left, *op, right, auth)
            .map(|truth| vec![verdict_filter(Edge::Policy.admits(truth))]),

        RlsPredicate::And(children) => {
            let mut combined = Vec::new();
            for child in children {
                combined.extend(substitute_to_scan_filters(child, auth)?);
            }
            Some(combined)
        }

        RlsPredicate::Or(children) => substitute_or(children, auth),

        RlsPredicate::Not(inner) => substitute_not(inner, auth),
    }
}

/// Lower an `OR` node. A child that cannot be resolved contributes nothing;
/// a child that lowers to `match_all` short-circuits the whole disjunction.
fn substitute_or(children: &[RlsPredicate], auth: &AuthContext) -> Option<Vec<ScanFilter>> {
    let mut clause_groups: Vec<Vec<ScanFilter>> = Vec::new();
    for child in children {
        if let Some(filters) = substitute_to_scan_filters(child, auth) {
            if filters.len() == 1 && filters[0].op == FilterOp::MatchAll {
                return Some(filters);
            }
            clause_groups.push(filters);
        }
    }

    if clause_groups.len() == 1
        && let Some(single) = clause_groups.pop()
    {
        return Some(single);
    }
    if clause_groups.is_empty() {
        return Some(vec![deny_filter()]);
    }

    Some(vec![ScanFilter {
        field: String::new(),
        op: FilterOp::Or,
        value: nodedb_types::Value::Null,
        clauses: clause_groups,
        expr: None,
    }])
}

/// Combine multiple policies according to their modes.
///
/// Final result: `(any permissive passes) AND (all restrictive pass)`.
///
/// Returns the combined `ScanFilter` list to inject into the query.
/// Empty return = no RLS policies (allow all).
pub fn combine_policies(
    policies: &[(RlsPredicate, PolicyMode)],
    auth: &AuthContext,
) -> Option<Vec<ScanFilter>> {
    if policies.is_empty() {
        return Some(Vec::new()); // No policies → allow all
    }

    let mut permissive: Vec<&RlsPredicate> = Vec::new();
    let mut restrictive: Vec<&RlsPredicate> = Vec::new();

    for (pred, mode) in policies {
        match mode {
            PolicyMode::Permissive => permissive.push(pred),
            PolicyMode::Restrictive => restrictive.push(pred),
        }
    }

    let mut combined = Vec::new();

    // Permissive: OR-combine. If no permissive policies exist, default allow.
    if permissive.len() == 1 {
        combined.extend(substitute_to_scan_filters(permissive[0], auth)?);
    } else if permissive.len() > 1 {
        let or_children: Vec<RlsPredicate> = permissive.iter().map(|p| (*p).clone()).collect();
        let or_pred = RlsPredicate::Or(or_children);
        combined.extend(substitute_to_scan_filters(&or_pred, auth)?);
    }

    // Restrictive: AND-combine (each becomes additional filters).
    for pred in &restrictive {
        combined.extend(substitute_to_scan_filters(pred, auth)?);
    }

    Some(combined)
}

/// Lower a `NOT` node by negating the operator of the one comparison it
/// wraps. `LIKE` / `ILIKE` and composite children have no single negated
/// filter, so they deny.
fn substitute_not(inner: &RlsPredicate, auth: &AuthContext) -> Option<Vec<ScanFilter>> {
    match inner {
        RlsPredicate::AlwaysTrue => substitute_to_scan_filters(&RlsPredicate::AlwaysFalse, auth),
        RlsPredicate::AlwaysFalse => substitute_to_scan_filters(&RlsPredicate::AlwaysTrue, auth),
        RlsPredicate::Compare { field, op, value } => {
            let negated_op = match op {
                CompareOp::Eq => CompareOp::Ne,
                CompareOp::Ne => CompareOp::Eq,
                CompareOp::Gt => CompareOp::Lte,
                CompareOp::Gte => CompareOp::Lt,
                CompareOp::Lt => CompareOp::Gte,
                CompareOp::Lte => CompareOp::Gt,
                CompareOp::In => CompareOp::NotIn,
                CompareOp::NotIn => CompareOp::In,
                CompareOp::IsNull => CompareOp::IsNotNull,
                CompareOp::IsNotNull => CompareOp::IsNull,
                CompareOp::Like | CompareOp::ILike => {
                    let inner_filters = substitute_to_scan_filters(inner, auth)?;
                    return Some(vec![ScanFilter {
                        field: String::new(),
                        op: FilterOp::Not,
                        value: nodedb_types::Value::Null,
                        clauses: vec![inner_filters],
                        expr: None,
                    }]);
                }
            };
            substitute_to_scan_filters(
                &RlsPredicate::Compare {
                    field: field.clone(),
                    op: negated_op,
                    value: value.clone(),
                },
                auth,
            )
        }
        // A verdict negates under Kleene three-valued logic before Policy collapse.
        RlsPredicate::CompareValues { left, op, right } => compare_values(left, *op, right, auth)
            .map(|truth| vec![verdict_filter(Edge::Policy.admits(truth.not()))]),
        RlsPredicate::Contains { .. }
        | RlsPredicate::Intersects { .. }
        | RlsPredicate::And(_)
        | RlsPredicate::Or(_)
        | RlsPredicate::Not(_) => {
            let inner_filters = substitute_to_scan_filters(inner, auth)?;
            Some(vec![ScanFilter {
                field: String::new(),
                op: FilterOp::Not,
                value: nodedb_types::Value::Null,
                clauses: vec![inner_filters],
                expr: None,
            }])
        }
    }
}

#[cfg(test)]
#[path = "substitute_tests.rs"]
mod tests;
