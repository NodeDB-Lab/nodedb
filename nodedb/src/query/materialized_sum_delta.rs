// SPDX-License-Identifier: BUSL-1.1

//! The arithmetic one materialized-sum binding performs on one row image.
//!
//! Both planes need the SAME answer from the SAME inputs, exactly as they do
//! for the join keys next door in
//! [`materialized_sum_keys`](super::materialized_sum_keys). The Data Plane folds
//! a write's images into signed deltas inside the source write's transaction;
//! the Control Plane folds the row bodies a plan carries so it can settle a
//! CROSS-SHARD target's delta at plan time and ship it on its own task. A second
//! implementation of the amount rule would be free to drift from the first, and
//! a drift here is a stored total that disagrees with the `SUM(...)` over the
//! source rows.
//!
//! Everything here is pure: a binding and a document in, a decimal out. No
//! storage handle, no transaction, no plane state.

use rust_decimal::Decimal;

use nodedb_physical::physical_plan::MaterializedSumBinding;

/// Render a scalar JSON join key to the target primary-key string form:
/// strings verbatim, exact integers (`i64`/`u64`) as decimal, booleans as
/// `"true"`/`"false"`. Non-integer floats, nulls, arrays, and objects yield `None`.
pub(super) fn json_join_key(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) if n.is_i64() || n.is_u64() => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Render a scalar typed join key to the target primary-key string form:
/// strings/UUIDs/ULIDs verbatim, exact integers as decimal, booleans as
/// `"true"`/`"false"`. Floats, nulls, arrays, and objects yield `None`.
pub(super) fn value_join_key(value: &nodedb_types::Value) -> Option<String> {
    match value {
        nodedb_types::Value::String(s)
        | nodedb_types::Value::Uuid(s)
        | nodedb_types::Value::Ulid(s) => Some(s.clone()),
        nodedb_types::Value::Integer(i) => Some(i.to_string()),
        nodedb_types::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// The row's join-key value, or `None` when the row does not participate in the
/// binding at all.
///
/// Supports string, integer, and boolean scalars using the same rendering as
/// [`binding_join_keys`](super::materialized_sum_keys::binding_join_keys) and
/// target primary-key binding, so all paths agree on which rows participate.
pub fn binding_join_value(
    binding: &MaterializedSumBinding,
    doc: &serde_json::Value,
) -> Option<String> {
    doc.get(&binding.join_column).and_then(json_join_key)
}

/// Typed counterpart of [`binding_join_value`] over a `nodedb_types::Value` row.
pub fn binding_join_value_typed(
    binding: &MaterializedSumBinding,
    doc: &nodedb_types::Value,
) -> Option<String> {
    doc.get(&binding.join_column).and_then(value_join_key)
}

/// Evaluate the binding's value expression against one row image.
///
/// A materialized-sum binding fires on the write path, so a division or modulus
/// by zero fails the write rather than silently skipping the balance update. An
/// expression that evaluates to NULL or to something non-numeric contributes
/// zero — the row is in the binding but has nothing to add.
pub fn binding_amount(
    binding: &MaterializedSumBinding,
    doc: &serde_json::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Decimal> {
    let row = nodedb_types::Value::from(doc.clone());
    binding_amount_value(binding, &row, crs)
}

/// Typed counterpart of [`binding_amount`]: evaluates the value expression
/// directly over a `nodedb_types::Value` row so `Decimal`, `NaiveDateTime`,
/// and `DateTime` tags survive arithmetic and comparisons.
pub fn binding_amount_value(
    binding: &MaterializedSumBinding,
    row: &nodedb_types::Value,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Decimal> {
    let evaluated = binding
        .value_expr
        .eval(row, crs)
        .map_err(crate::Error::from)?;
    Ok(value_to_decimal(&evaluated).unwrap_or(Decimal::ZERO))
}

/// Convert a typed `nodedb_types::Value` to `rust_decimal::Decimal`.
pub fn value_to_decimal(v: &nodedb_types::Value) -> Option<Decimal> {
    match v {
        nodedb_types::Value::Decimal(d) => Some(*d),
        nodedb_types::Value::Integer(i) => Some(Decimal::from(*i)),
        nodedb_types::Value::Float(f) => Decimal::try_from(*f).ok(),
        nodedb_types::Value::String(s) => s.parse::<Decimal>().ok(),
        _ => None,
    }
}

/// Convert a JSON value to `rust_decimal::Decimal`.
///
/// Strings parse exactly, which is how a balance survives more than 15
/// significant digits: the stored total is a string for the same reason.
pub fn json_to_decimal(v: &serde_json::Value) -> Option<Decimal> {
    match v {
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Some(Decimal::from(i))
            } else {
                n.as_f64().and_then(|f| Decimal::try_from(f).ok())
            }
        }
        serde_json::Value::String(s) => s.parse::<Decimal>().ok(),
        _ => None,
    }
}

/// Add two `Decimal` values, returning [`crate::Error::NumericValueOutOfRange`]
/// on overflow instead of panicking.
pub fn checked_decimal_add(lhs: Decimal, rhs: Decimal, context: &str) -> crate::Result<Decimal> {
    lhs.checked_add(rhs)
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!("materialized sum overflow in {context}"),
        })
}

/// Subtract two `Decimal` values, returning [`crate::Error::NumericValueOutOfRange`]
/// on overflow instead of panicking.
pub fn checked_decimal_sub(lhs: Decimal, rhs: Decimal, context: &str) -> crate::Result<Decimal> {
    lhs.checked_sub(rhs)
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!("materialized sum overflow in {context}"),
        })
}

/// Sum the amounts a set of INSERT-shaped row images contributes, per join
/// value, preserving first-seen order.
///
/// Insert-shaped only, and deliberately so: a plan carries the body a row will
/// HAVE, never the body it had, so an update's difference and a delete's
/// reversal cannot be derived from the plan alone. Those shapes are folded on
/// the Data Plane, from the real pre- and post-images, where the answer is
/// exact.
pub fn binding_insert_deltas(
    binding: &MaterializedSumBinding,
    docs: &[serde_json::Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<(String, Decimal)>> {
    let mut totals: Vec<(String, Decimal)> = Vec::new();
    for doc in docs {
        let Some(join_value) = binding_join_value(binding, doc) else {
            continue;
        };
        let amount = binding_amount(binding, doc, crs)?;
        match totals.iter().position(|(value, _)| *value == join_value) {
            Some(index) => {
                totals[index].1 =
                    checked_decimal_add(totals[index].1, amount, &binding.target_collection)?;
            }
            None => totals.push((join_value, amount)),
        }
    }
    Ok(totals)
}

/// Typed counterpart of [`binding_insert_deltas`] over `nodedb_types::Value` rows.
pub fn binding_insert_deltas_value(
    binding: &MaterializedSumBinding,
    docs: &[nodedb_types::Value],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<(String, Decimal)>> {
    let mut totals: Vec<(String, Decimal)> = Vec::new();
    for doc in docs {
        let Some(join_value) = binding_join_value_typed(binding, doc) else {
            continue;
        };
        let amount = binding_amount_value(binding, doc, crs)?;
        match totals.iter().position(|(value, _)| *value == join_value) {
            Some(index) => {
                totals[index].1 =
                    checked_decimal_add(totals[index].1, amount, &binding.target_collection)?;
            }
            None => totals.push((join_value, amount)),
        }
    }
    Ok(totals)
}

#[cfg(test)]
#[path = "materialized_sum_delta_tests.rs"]
mod tests;
