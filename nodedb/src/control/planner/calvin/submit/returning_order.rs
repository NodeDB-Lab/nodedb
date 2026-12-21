// SPDX-License-Identifier: BUSL-1.1

//! The order the participants of a Calvin write evaluate their `RETURNING`
//! lists in.
//!
//! The plans of one request run in statement order, so a later statement's
//! list sees every sequence change an earlier statement made: its
//! `currval`, and the next value its `nextval` draws. Each participant
//! evaluates its own plans before it votes. A plan whose list reads or
//! changes a sequence follows every earlier plan that changes it: its
//! participants wait for the earlier plans' changes before they evaluate.
//! A plan that changes a sequence and runs on several vShards follows
//! itself: its participants evaluate one after another, by vShard.
//!
//! The order is closed: a plan follows every plan an earlier plan it
//! follows follows. So a participant seeds its session with every change
//! the changes it reads were made after, in statement order, and each
//! earlier participant sends its changes to every participant that seeds
//! them.
//!
//! Every other plan evaluates at once, in parallel with the rest.

use std::collections::BTreeSet;

use nodedb_cluster::calvin::types::PlanReturning;
use nodedb_query::expr::SqlExpr;
use nodedb_types::{ReturningColumns, ReturningItem, ReturningSpec, Value};

use crate::Error;

/// The sequence accessors of one `RETURNING` list.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub(super) struct PlanAccessors {
    /// Sequences an accessor names by a text literal, as written.
    pub touched: BTreeSet<String>,
    /// Sequences a `nextval` or `setval` names by a text literal.
    pub changed: BTreeSet<String>,
    /// Whether an accessor names its sequence at run time. Such a list can
    /// read or change any sequence.
    pub dynamic: bool,
}

impl PlanAccessors {
    /// The accessors of every computed item of `spec`.
    pub(super) fn of(spec: &ReturningSpec) -> crate::Result<Self> {
        let mut accessors = Self::default();
        if let ReturningColumns::Named(items) = &spec.columns {
            for item in items {
                if let ReturningItem::Computed { expression, name } = item {
                    let expression =
                        zerompk::from_msgpack::<SqlExpr>(expression).map_err(|error| {
                            Error::Codec {
                                detail: format!("RETURNING expression {name:?} decode: {error}"),
                            }
                        })?;
                    accessors.collect(&expression);
                }
            }
        }
        Ok(accessors)
    }

    fn changes_any(&self) -> bool {
        self.dynamic || !self.changed.is_empty()
    }

    fn touches_any(&self) -> bool {
        self.dynamic || !self.touched.is_empty()
    }

    /// Whether a list with these accessors follows `earlier`, a list that
    /// runs before it: `earlier` changes a sequence this list reads or
    /// changes. Sequence names compare without ASCII case.
    pub(super) fn follows(&self, earlier: &Self) -> bool {
        if !earlier.changes_any() || !self.touches_any() {
            return false;
        }
        if earlier.dynamic || self.dynamic {
            return true;
        }
        earlier.changed.iter().any(|changed| {
            self.touched
                .iter()
                .any(|touched| touched.eq_ignore_ascii_case(changed))
        })
    }

    /// Add every accessor in `expr`. Exhaustive over [`SqlExpr`], so a new
    /// variant must decide how it holds an accessor.
    fn collect(&mut self, expr: &SqlExpr) {
        match expr {
            SqlExpr::Column(_)
            | SqlExpr::Literal(_)
            | SqlExpr::OldColumn(_)
            | SqlExpr::ExcludedColumn(_) => {}
            SqlExpr::BinaryOp { left, right, .. }
            | SqlExpr::NullIf(left, right)
            | SqlExpr::QuantifiedCompare { left, right, .. } => {
                self.collect(left);
                self.collect(right);
            }
            SqlExpr::Negate(inner)
            | SqlExpr::Cast { expr: inner, .. }
            | SqlExpr::IsNull { expr: inner, .. } => self.collect(inner),
            SqlExpr::Case {
                operand,
                when_thens,
                else_expr,
            } => {
                for inner in operand.iter().chain(else_expr.iter()) {
                    self.collect(inner);
                }
                for (when, then) in when_thens {
                    self.collect(when);
                    self.collect(then);
                }
            }
            SqlExpr::Coalesce(items) => {
                for item in items {
                    self.collect(item);
                }
            }
            SqlExpr::Function { name, args } => {
                let lowered = name.to_ascii_lowercase();
                if matches!(lowered.as_str(), "nextval" | "currval" | "setval") {
                    match args.first() {
                        Some(SqlExpr::Literal(Value::String(sequence))) => {
                            self.touched.insert(sequence.clone());
                            if lowered != "currval" {
                                self.changed.insert(sequence.clone());
                            }
                        }
                        _ => self.dynamic = true,
                    }
                }
                for arg in args {
                    self.collect(arg);
                }
            }
        }
    }
}

/// Set `sequence_after` on every entry of `entries`, ascending by plan
/// index, closed over the plans each earlier plan follows. `accessors` is
/// parallel to `entries`, the entries ascend by plan index, and each
/// entry's `vshards` is set.
pub(super) fn order_sequences(entries: &mut [PlanReturning], accessors: &[PlanAccessors]) {
    let mut closed: Vec<BTreeSet<u32>> = Vec::with_capacity(entries.len());
    for (at, entry) in entries.iter().enumerate() {
        let mut after = BTreeSet::new();
        if let Some(own) = accessors.get(at) {
            for (earlier, list) in accessors.iter().enumerate().take(at) {
                if own.follows(list) {
                    after.insert(entries[earlier].plan_index);
                    if let Some(theirs) = closed.get(earlier) {
                        after.extend(theirs.iter().copied());
                    }
                }
            }
            if entry.vshards.len() > 1 && own.follows(own) {
                after.insert(entry.plan_index);
            }
        }
        closed.push(after);
    }
    for (entry, after) in entries.iter_mut().zip(closed) {
        entry.sequence_after = after.into_iter().collect();
    }
}

#[cfg(test)]
#[path = "returning_order_tests.rs"]
mod tests;
