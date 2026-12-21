// SPDX-License-Identifier: BUSL-1.1

//! The one consolidated write-class predicate.
//!
//! `plan_is_write` is the single source of truth for "does this plan mutate
//! shard key state" — used by the SPSC enqueue chokepoint and (in a follow-up
//! change) by the write-admission gate's lock acquisition. It is DERIVED from
//! the exhaustive [`required_permission`] mapping rather than re-listing the
//! write op variants, so there is exactly one place the write/read split is
//! decided and a new `PhysicalPlan` variant cannot silently miss it.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::identity::{Permission, required_permission};
use nodedb_physical::physical_plan::{ColumnarOp, MetaOp};

/// Whether a physical plan is a base-state write — one that mutates a shard's
/// committed key state and therefore must pass the write-admission gate.
///
/// Derived from the exhaustive [`required_permission`] mapping: a plan is a
/// base-state write iff it requires [`Permission::Write`], MINUS the
/// per-transaction overlay / savepoint control ops. DDL / schema changes
/// ([`Permission::Alter`], `Create`, `Drop`, `Admin`) are excluded by
/// `required_permission` already — they are not part of the transactional
/// read/write set the gate serializes.
///
/// The carve-out ops below require Write permission but stage into the
/// transaction's overlay rather than committed base state (the real base write
/// happens at COMMIT via `MetaOp::TransactionBatch`, which IS a write here), so
/// they are Exempt from the gate — not a third write classification, only the
/// overlay ops subtracted from the one write set.
///
/// A columnar truncate that erases history requires [`Permission::Admin`]. It
/// still clears base state, so it is added to the write set here.
///
/// A columnar resolve pass (`ColumnarOp::ResolveDml`) requires the `Write`
/// grant but mutates nothing: it reports the rows a governed UPDATE/DELETE
/// writes. It is subtracted from the write set, so it routes as a read to
/// the node that holds its rows.
pub fn plan_is_write(plan: &PhysicalPlan) -> bool {
    if matches!(
        plan,
        PhysicalPlan::Columnar(ColumnarOp::Truncate {
            erase_history: true,
            ..
        })
    ) {
        return true;
    }
    if matches!(
        plan,
        PhysicalPlan::Columnar(ColumnarOp::ResolveDml { .. })
            | PhysicalPlan::Meta(
                MetaOp::StageWrite { .. }
                    | MetaOp::MarkSavepoint { .. }
                    | MetaOp::RollbackToSavepoint { .. }
                    | MetaOp::StageSourcePage { .. }
                    | MetaOp::ClassifyStagedWrite { .. },
            )
    ) {
        return false;
    }
    matches!(required_permission(plan), Permission::Write)
}

#[cfg(test)]
#[path = "plan_is_write_tests.rs"]
mod tests;
