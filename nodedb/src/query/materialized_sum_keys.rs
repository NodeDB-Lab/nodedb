// SPDX-License-Identifier: BUSL-1.1

//! The join-key values a set of row images needs resolved before a
//! materialized-sum binding can be folded onto its target rows.
//!
//! Both planes need the SAME answer from the SAME inputs. The Control Plane
//! computes it over the rows a reconnaissance scan returned, so it knows which
//! join values to resolve into target-row surrogates; the Data-Plane leader
//! recomputes it over the rows the write ACTUALLY matched, so it can refuse to
//! write when the two disagree. A second implementation of this fold would be
//! free to drift from the first, and a drift here is a stored total that
//! disagrees with the `SUM(...)` over the source rows — so the fold lives in one
//! plane-neutral place.
//!
//! Everything here is pure: documents in, join values out. No storage handle, no
//! transaction, no plane state.

use nodedb_physical::physical_plan::{MaterializedSumBinding, ResolvedSumTarget, UpdateValue};

/// Sorted, distinct join values `binding` needs resolved for `rows`, given the
/// statement's `SET` assignments.
///
/// Each row contributes its CURRENT join value and — when the statement assigns
/// the binding's join column — the value that column will hold afterwards. Both
/// sides are needed: an update that rewrites the join key debits the target it
/// leaves and credits the one it joins, so a resolution covering one side only
/// leaves the other's total wrong.
///
/// A row whose join column is absent or not a scalar string/integer/boolean
/// does not participate in the binding at all, matching the delta fold rule.
///
/// `updates` is empty for a statement that writes no assignments (a delete, a
/// truncate) and for a caller that hands in the POST-images itself rather than
/// asking for them to be derived.
pub fn binding_join_keys(
    binding: &MaterializedSumBinding,
    updates: &[(String, UpdateValue)],
    rows: &[serde_json::Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<String>> {
    let assignment = updates
        .iter()
        .find(|(field, _)| *field == binding.join_column)
        .map(|(_, value)| value);

    let mut keys: Vec<String> = Vec::new();
    for row in rows {
        if let Some(value) = join_key_value(row.get(&binding.join_column)) {
            keys.push(value);
        }
    }

    match assignment {
        // A literal assignment is a plan constant — the same post-image join
        // value for every matched row — so it is decoded once rather than per
        // row. A literal that will not decode is the field the write path
        // silently leaves unassigned, so it contributes no new join value here
        // either.
        Some(UpdateValue::Literal(bytes)) => {
            if !rows.is_empty()
                && let Ok(decoded) = nodedb_types::json_from_msgpack(bytes)
                && let Some(value) = join_key_value(Some(&decoded))
            {
                keys.push(value);
            }
        }
        // An expression assignment is evaluated against the row's PRE-image,
        // which is what the write path evaluates it against: assignments in one
        // statement do not observe each other.
        Some(UpdateValue::Expr(expr)) => {
            for row in rows {
                let evaluated = expr
                    .eval(&nodedb_types::Value::from(row.clone()), crs)
                    .map_err(crate::Error::from)?;
                if let Some(value) = join_key_value(Some(&serde_json::Value::from(evaluated))) {
                    keys.push(value);
                }
            }
        }
        None => {}
    }

    keys.sort();
    keys.dedup();
    Ok(keys)
}

/// The first value in `required` that `resolved` does not bind a surrogate to
/// FOR `target_collection`.
///
/// The target collection is part of the question, not context: a resolution
/// entry for some other binding's target happens to carry the same join value
/// and answers nothing here. Ignoring it would report coverage the write does
/// not have, and the fold would then address the wrong row.
///
/// `None` means the resolution covers every row this binding will address.
pub fn missing_join_key<'a>(
    target_collection: &str,
    required: &'a [String],
    resolved: &[ResolvedSumTarget],
) -> Option<&'a str> {
    required.iter().map(String::as_str).find(|key| {
        !resolved
            .iter()
            .any(|entry| entry.addresses(target_collection, key))
    })
}

/// Scalar join-key extraction aligned with [`super::materialized_sum_delta::binding_join_value`].
fn join_key_value(value: Option<&serde_json::Value>) -> Option<String> {
    value.and_then(super::materialized_sum_delta::json_join_key)
}

/// Typed counterpart of [`binding_join_keys`]: evaluates expression assignments
/// directly against `nodedb_types::Value` rows so `Decimal` and `Timestamp`
/// columns keep their types.
pub fn binding_join_keys_value(
    binding: &MaterializedSumBinding,
    updates: &[(String, UpdateValue)],
    rows: &[nodedb_types::Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<String>> {
    let assignment = updates
        .iter()
        .find(|(field, _)| *field == binding.join_column)
        .map(|(_, value)| value);

    let mut keys: Vec<String> = Vec::new();
    for row in rows {
        if let Some(value) = row
            .get(&binding.join_column)
            .and_then(super::materialized_sum_delta::value_join_key)
        {
            keys.push(value);
        }
    }

    match assignment {
        Some(UpdateValue::Literal(bytes)) => {
            if !rows.is_empty()
                && let Ok(decoded) = nodedb_types::value_from_msgpack(bytes)
                && let Some(value) = super::materialized_sum_delta::value_join_key(&decoded)
            {
                keys.push(value);
            }
        }
        Some(UpdateValue::Expr(expr)) => {
            for row in rows {
                let evaluated = expr.eval(row, crs).map_err(crate::Error::from)?;
                if let Some(value) = super::materialized_sum_delta::value_join_key(&evaluated) {
                    keys.push(value);
                }
            }
        }
        None => {}
    }

    keys.sort();
    keys.dedup();
    Ok(keys)
}

#[cfg(test)]
#[path = "materialized_sum_keys_tests.rs"]
mod tests;
