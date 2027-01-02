// SPDX-License-Identifier: BUSL-1.1

//! The pre-/post-image arithmetic one materialized-sum binding performs, and
//! the post-image a statement's assignments produce.
//!
//! Both planes need the SAME answer from the SAME inputs, exactly as they do
//! for the join keys in [`materialized_sum_keys`](super::materialized_sum_keys)
//! and the amounts in [`materialized_sum_delta`](super::materialized_sum_delta).
//!
//! * the **Data Plane** folds a write's real images inside the source write's
//!   transaction, for every target that shares the source's core;
//! * the **Control Plane** folds the images it can read at plan time — the
//!   stored row a point write rewrites, the rows a predicate matches — so it can
//!   settle a CROSS-SHARD target's delta and ship it on a task of its own.
//!
//! A second implementation of the difference rule would be free to drift from
//! the first, and a drift here is a stored total that disagrees with the
//! `SUM(...)` over the source rows. So the rule lives here once and both planes
//! call it.
//!
//! Everything is pure: documents in, decimals out. No storage handle, no
//! transaction, no plane state.

use rust_decimal::Decimal;

use nodedb_physical::physical_plan::{MaterializedSumBinding, UpdateValue};

use super::materialized_sum_delta::{
    binding_amount, binding_amount_value, binding_join_value, binding_join_value_typed,
    checked_decimal_add, checked_decimal_sub,
};

/// One signed contribution a write makes to one target row's running total.
///
/// `join_value` is the JOIN-KEY VALUE the source row carries, not a storage
/// key: it selects which resolved target-row surrogate addresses the row to
/// write.
#[derive(Debug, Clone, PartialEq)]
pub struct BindingDelta {
    /// Value of the source row's join column.
    pub join_value: String,
    /// Signed amount to add to the target's balance column. Negative on the
    /// losing side of a DELETE or a join-key move.
    pub delta: Decimal,
}

/// Fold one binding over one write's pre-/post-image pair into the signed
/// deltas it owes.
///
/// `old` is `None` for an INSERT-shaped write and `new` is `None` for a
/// DELETE-shaped one; both `None` is a write that touched no row and owes
/// nothing.
///
/// # The join-key move
///
/// A pair whose join key CHANGED yields TWO deltas against TWO target rows: the
/// old one loses the row's old value, the new one gains its new one. The old
/// side comes first, which is the order both planes' callers rely on when they
/// pair a delta with the task that carries it.
///
/// A row that carries no join value contributes nothing: it does not
/// participate in the binding at all, so there is no target for it to move
/// value onto.
pub fn binding_image_deltas(
    binding: &MaterializedSumBinding,
    old: Option<&serde_json::Value>,
    new: Option<&serde_json::Value>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<BindingDelta>> {
    match (old, new) {
        (None, None) => Ok(Vec::new()),
        (None, Some(new_doc)) => Ok(single(binding, new_doc, Sign::Plus, crs)?
            .into_iter()
            .collect()),
        (Some(old_doc), None) => Ok(single(binding, old_doc, Sign::Minus, crs)?
            .into_iter()
            .collect()),
        (Some(old_doc), Some(new_doc)) => {
            let old_target = binding_join_value(binding, old_doc);
            let new_target = binding_join_value(binding, new_doc);
            match (old_target, new_target) {
                // Same target: only the DIFFERENCE moves. Re-adding the new
                // value in full would double-count the row's old contribution.
                (Some(old_target), Some(new_target)) if old_target == new_target => {
                    let delta = checked_decimal_sub(
                        binding_amount(binding, new_doc, crs)?,
                        binding_amount(binding, old_doc, crs)?,
                        &binding.target_collection,
                    )?;
                    Ok(vec![BindingDelta {
                        join_value: new_target,
                        delta,
                    }])
                }
                // The join-key move: two targets, two writes, opposite signs.
                (Some(old_target), Some(new_target)) => Ok(vec![
                    BindingDelta {
                        join_value: old_target,
                        delta: -binding_amount(binding, old_doc, crs)?,
                    },
                    BindingDelta {
                        join_value: new_target,
                        delta: binding_amount(binding, new_doc, crs)?,
                    },
                ]),
                // The row left the binding (its join column was cleared) or
                // joined it (the column was set). One side only.
                (Some(old_target), None) => Ok(vec![BindingDelta {
                    join_value: old_target,
                    delta: -binding_amount(binding, old_doc, crs)?,
                }]),
                (None, Some(new_target)) => Ok(vec![BindingDelta {
                    join_value: new_target,
                    delta: binding_amount(binding, new_doc, crs)?,
                }]),
                (None, None) => Ok(Vec::new()),
            }
        }
    }
}

/// Sum a set of image pairs' deltas per join value, preserving first-seen
/// order.
///
/// Two rows moving value onto the same target settle as ONE balance write: the
/// target row is read and written once, whichever plane performs the write.
pub fn coalesce_binding_deltas(deltas: Vec<BindingDelta>) -> crate::Result<Vec<(String, Decimal)>> {
    let mut totals: Vec<(String, Decimal)> = Vec::with_capacity(deltas.len());
    for entry in deltas {
        match totals
            .iter()
            .position(|(join_value, _)| *join_value == entry.join_value)
        {
            Some(index) => {
                totals[index].1 =
                    checked_decimal_add(totals[index].1, entry.delta, &entry.join_value)?;
            }
            None => totals.push((entry.join_value, entry.delta)),
        }
    }
    Ok(totals)
}

/// The document a statement's `SET` assignments produce from one pre-image.
///
/// Assignments are evaluated against the PRE-image snapshot, so a later
/// assignment observing a column an earlier one wrote still sees the pre-update
/// value — the rule the write path applies, and the one
/// [`binding_join_keys`](super::materialized_sum_keys::binding_join_keys)
/// already applies to the join column alone.
///
/// A literal that will not decode is the field the write path silently leaves
/// unassigned, so it is left unassigned here too. An expression that will not
/// evaluate fails the statement, exactly as it does on the write path.
///
/// Generated columns are NOT recomputed here: their definitions are catalog
/// state and the write path recomputes them from the stored row. A binding
/// whose value or join column is itself a generated column therefore folds from
/// the assigned columns only — the same approximation
/// [`binding_join_keys`](super::materialized_sum_keys::binding_join_keys)
/// makes.
pub fn apply_update_assignments(
    doc: &serde_json::Value,
    updates: &[(String, UpdateValue)],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<serde_json::Value> {
    assign(doc, updates, None, crs)
}

/// The document an UPSERT's CONFLICT branch produces from the stored row and
/// the body the statement submitted.
///
/// The conflict branch has two forms and they produce different post-images, so
/// both are spelled out here rather than approximated by one of them:
///
/// * with no `ON CONFLICT DO UPDATE SET` assignments, the submitted body is
///   OVERLAID onto the stored row — the columns it carries win, the ones it
///   omits are kept;
/// * with assignments, the stored row is rewritten by them, and `EXCLUDED.col`
///   resolves against the SUBMITTED body.
///
/// Both are what the write path does. Evaluating the assignments without the
/// submitted body would resolve every `EXCLUDED.col` to NULL — and
/// `SET amount = EXCLUDED.amount`, the ordinary way to write this statement,
/// would then fold as if the row's value had been cleared: the target loses the
/// row's whole old contribution instead of gaining the difference.
pub fn apply_conflict_assignments(
    stored: &serde_json::Value,
    submitted: &serde_json::Value,
    updates: &[(String, UpdateValue)],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<serde_json::Value> {
    if updates.is_empty() {
        return Ok(overlay(stored, submitted));
    }
    assign(stored, updates, Some(submitted), crs)
}

/// Apply a statement's assignments to one pre-image, with `excluded` standing in
/// for the `EXCLUDED.*` row when the statement has one.
///
/// `None` leaves `EXCLUDED.col` resolving to NULL, which is what the evaluator
/// does for a statement that carries no such row at all.
fn assign(
    doc: &serde_json::Value,
    updates: &[(String, UpdateValue)],
    excluded: Option<&serde_json::Value>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<serde_json::Value> {
    if updates.is_empty() {
        return Ok(doc.clone());
    }
    let snapshot = nodedb_types::Value::from(doc.clone());
    let excluded_row = excluded.map(|row| nodedb_types::Value::from(row.clone()));
    let mut post = doc.clone();
    let Some(object) = post.as_object_mut() else {
        return Ok(post);
    };
    for (field, value) in updates {
        match value {
            UpdateValue::Literal(bytes) => {
                if let Ok(decoded) = nodedb_types::json_from_msgpack(bytes) {
                    object.insert(field.clone(), decoded);
                }
            }
            UpdateValue::Expr(expr) => {
                let evaluated = match &excluded_row {
                    Some(row) => expr.eval_with_excluded(&snapshot, row, crs),
                    None => expr.eval(&snapshot, crs),
                }
                .map_err(crate::Error::from)?;
                object.insert(field.clone(), serde_json::Value::from(evaluated));
            }
        }
    }
    Ok(post)
}

/// Overlay `submitted`'s fields onto `stored`, the merge an UPSERT with no
/// conflict assignments performs. Two images that are not both objects resolve
/// to the submitted one entirely, exactly as the write path's merge does.
fn overlay(stored: &serde_json::Value, submitted: &serde_json::Value) -> serde_json::Value {
    match (stored.as_object(), submitted.as_object()) {
        (Some(base), Some(incoming)) => {
            let mut merged = base.clone();
            for (field, value) in incoming {
                merged.insert(field.clone(), value.clone());
            }
            serde_json::Value::Object(merged)
        }
        _ => submitted.clone(),
    }
}

/// Which way a single-image contribution points.
enum Sign {
    Plus,
    Minus,
}

/// The one delta a single row image contributes, or `None` when the row does
/// not participate in the binding.
fn single(
    binding: &MaterializedSumBinding,
    doc: &serde_json::Value,
    sign: Sign,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Option<BindingDelta>> {
    let Some(join_value) = binding_join_value(binding, doc) else {
        return Ok(None);
    };
    let amount = binding_amount(binding, doc, crs)?;
    Ok(Some(BindingDelta {
        join_value,
        delta: match sign {
            Sign::Plus => amount,
            Sign::Minus => -amount,
        },
    }))
}

/// Typed counterpart of [`binding_image_deltas`] over `nodedb_types::Value`
/// row images, preserving `Decimal`, `NaiveDateTime`, and `DateTime` tags
/// during expression evaluation.
pub fn binding_image_deltas_value(
    binding: &MaterializedSumBinding,
    old: Option<&nodedb_types::Value>,
    new: Option<&nodedb_types::Value>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<BindingDelta>> {
    match (old, new) {
        (None, None) => Ok(Vec::new()),
        (None, Some(new_doc)) => Ok(single_value(binding, new_doc, Sign::Plus, crs)?
            .into_iter()
            .collect()),
        (Some(old_doc), None) => Ok(single_value(binding, old_doc, Sign::Minus, crs)?
            .into_iter()
            .collect()),
        (Some(old_doc), Some(new_doc)) => {
            let old_target = binding_join_value_typed(binding, old_doc);
            let new_target = binding_join_value_typed(binding, new_doc);
            match (old_target, new_target) {
                (Some(old_target), Some(new_target)) if old_target == new_target => {
                    let delta = checked_decimal_sub(
                        binding_amount_value(binding, new_doc, crs)?,
                        binding_amount_value(binding, old_doc, crs)?,
                        &binding.target_collection,
                    )?;
                    Ok(vec![BindingDelta {
                        join_value: new_target,
                        delta,
                    }])
                }
                (Some(old_target), Some(new_target)) => Ok(vec![
                    BindingDelta {
                        join_value: old_target,
                        delta: -binding_amount_value(binding, old_doc, crs)?,
                    },
                    BindingDelta {
                        join_value: new_target,
                        delta: binding_amount_value(binding, new_doc, crs)?,
                    },
                ]),
                (Some(old_target), None) => Ok(vec![BindingDelta {
                    join_value: old_target,
                    delta: -binding_amount_value(binding, old_doc, crs)?,
                }]),
                (None, Some(new_target)) => Ok(vec![BindingDelta {
                    join_value: new_target,
                    delta: binding_amount_value(binding, new_doc, crs)?,
                }]),
                (None, None) => Ok(Vec::new()),
            }
        }
    }
}

/// Typed counterpart of [`apply_update_assignments`] over a `nodedb_types::Value`
/// pre-image.
pub fn apply_update_assignments_value(
    doc: &nodedb_types::Value,
    updates: &[(String, UpdateValue)],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<nodedb_types::Value> {
    assign_value(doc, updates, None, crs)
}

/// Typed counterpart of [`apply_conflict_assignments`] over typed
/// `nodedb_types::Value` stored and submitted rows.
pub fn apply_conflict_assignments_value(
    stored: &nodedb_types::Value,
    submitted: &nodedb_types::Value,
    updates: &[(String, UpdateValue)],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<nodedb_types::Value> {
    if updates.is_empty() {
        return Ok(overlay_value(stored, submitted));
    }
    assign_value(stored, updates, Some(submitted), crs)
}

fn assign_value(
    doc: &nodedb_types::Value,
    updates: &[(String, UpdateValue)],
    excluded: Option<&nodedb_types::Value>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<nodedb_types::Value> {
    if updates.is_empty() {
        return Ok(doc.clone());
    }
    let mut post = doc.clone();
    let nodedb_types::Value::Object(object) = &mut post else {
        return Ok(post);
    };
    for (field, value) in updates {
        match value {
            UpdateValue::Literal(bytes) => {
                if let Ok(decoded) = nodedb_types::value_from_msgpack(bytes) {
                    object.insert(field.clone(), decoded);
                }
            }
            UpdateValue::Expr(expr) => {
                let evaluated = match excluded {
                    Some(row) => expr.eval_with_excluded(doc, row, crs),
                    None => expr.eval(doc, crs),
                }
                .map_err(crate::Error::from)?;
                object.insert(field.clone(), evaluated);
            }
        }
    }
    Ok(post)
}

fn overlay_value(
    stored: &nodedb_types::Value,
    submitted: &nodedb_types::Value,
) -> nodedb_types::Value {
    match (stored, submitted) {
        (nodedb_types::Value::Object(base), nodedb_types::Value::Object(incoming)) => {
            let mut merged = base.clone();
            for (field, value) in incoming {
                merged.insert(field.clone(), value.clone());
            }
            nodedb_types::Value::Object(merged)
        }
        _ => submitted.clone(),
    }
}

fn single_value(
    binding: &MaterializedSumBinding,
    doc: &nodedb_types::Value,
    sign: Sign,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Option<BindingDelta>> {
    let Some(join_value) = binding_join_value_typed(binding, doc) else {
        return Ok(None);
    };
    let amount = binding_amount_value(binding, doc, crs)?;
    Ok(Some(BindingDelta {
        join_value,
        delta: match sign {
            Sign::Plus => amount,
            Sign::Minus => -amount,
        },
    }))
}

#[cfg(test)]
#[path = "materialized_sum_images_tests.rs"]
mod tests;
