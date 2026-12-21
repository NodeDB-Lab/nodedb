// SPDX-License-Identifier: BUSL-1.1

//! Whether a write's `RETURNING` contract can fail once its source commits.
//!
//! A write whose list cannot fail answers its rows after the commit with no
//! risk of an error past the stored write. Every other contract write
//! evaluates its list before the commit.
//!
//! A list cannot fail only when all of these hold:
//!
//! - Every item is a column, `*`, or a literal. A function call, operator,
//!   cast or sequence accessor can raise an error.
//! - The write changes at most one row by construction: a point insert,
//!   put, upsert, update or delete by primary key. An `INSERT ... SELECT`
//!   copies an unbounded row count, so it counts only when no response
//!   limit applies: no row, column, cell or byte limit.
//! - One row of the list fits the configured row, column and cell limits,
//!   and its payload bound fits `network.max_query_result_bytes`.
//!
//! Every stored row image is at most `MAX_ROW_IMAGE_BYTES`, so a column
//! cell renders to a bounded size (see `payload_bound`). A literal's cell is
//! exact. A `*` expands to the row's fields: a strict collection declares
//! how many, and a schemaless row has no field cap. So a `*` on a schemaless
//! collection fits only with no column, cell or byte limit.

use nodedb_cluster::calvin::types::AnnouncedColumn;
use nodedb_physical::physical_plan::{
    DocumentOp, KvOp, PhysicalPlan, VectorOp, VectorWriteTargets,
};
use nodedb_physical::physical_task::PhysicalTask;
use nodedb_types::config::tuning::NetworkTuning;

use super::list_shape::{ListShape, RowFields};
use super::precommit::ReturningLimits;

/// Whether `plan`'s `RETURNING` contract can fail under the limits `network`
/// sets. `fields` is what a `*` expands to on the plan's collection.
/// `announced` is the columns the statement announced, or `None` when it
/// announced none. A plan with no contract has nothing to fail.
pub fn returning_can_fail(
    plan: &PhysicalPlan,
    network: &NetworkTuning,
    fields: RowFields,
    announced: Option<&[AnnouncedColumn]>,
) -> bool {
    let Some(list) = plan
        .returning_target()
        .and_then(|(_, spec)| spec.precommit.as_ref())
    else {
        return false;
    };
    let limits = ReturningLimits::from_tuning(network);
    if !writes_at_most_one_row(plan) && !(copies_rows(plan) && limits.unlimited()) {
        return true;
    }
    match ListShape::of(list) {
        Some(shape) => !shape.fits_one_row(&limits, fields, announced),
        None => true,
    }
}

/// Whether any task of one statement's `tasks` carries a contract that can
/// fail. `fields_of` gives what a `*` expands to on a task plan's
/// collection.
pub fn tasks_returning_can_fail(
    tasks: &[PhysicalTask],
    network: &NetworkTuning,
    announced: Option<&[AnnouncedColumn]>,
    fields_of: impl Fn(&PhysicalPlan) -> RowFields,
) -> bool {
    tasks
        .iter()
        .any(|task| returning_can_fail(&task.plan, network, fields_of(&task.plan), announced))
}

/// Whether `plan` is an `INSERT ... SELECT`, which copies an unbounded
/// row count page by page.
fn copies_rows(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Document(DocumentOp::InsertSelect { .. })
    )
}

/// Whether `plan` changes at most one row by construction. A variant not
/// listed here counts as many rows, so a new variant can fail until it is
/// listed.
fn writes_at_most_one_row(plan: &PhysicalPlan) -> bool {
    matches!(
        plan,
        PhysicalPlan::Document(
            DocumentOp::PointInsert { .. }
                | DocumentOp::PointPut { .. }
                | DocumentOp::Upsert { .. }
                | DocumentOp::PointUpdate { .. }
                | DocumentOp::PointDelete { .. },
        ) | PhysicalPlan::Kv(
            KvOp::Insert { .. }
                | KvOp::InsertIfAbsent { .. }
                | KvOp::InsertOnConflictUpdate { .. }
                | KvOp::Put { .. }
                | KvOp::FieldSet { .. },
        ) | PhysicalPlan::Vector(
            VectorOp::DirectInsert { .. }
                | VectorOp::DirectInsertIfAbsent { .. }
                | VectorOp::DirectUpsert { .. },
        )
    ) || matches!(plan, PhysicalPlan::Kv(KvOp::Delete { keys, .. }) if keys.len() <= 1)
        || matches!(
            plan,
            PhysicalPlan::Vector(
                VectorOp::DirectUpdate {
                    targets: VectorWriteTargets::Surrogates(surrogates),
                    ..
                } | VectorOp::DirectDelete {
                    targets: VectorWriteTargets::Surrogates(surrogates),
                    ..
                }
            ) if surrogates.len() <= 1
        )
}

#[cfg(test)]
#[path = "fallibility_tests.rs"]
mod tests;
