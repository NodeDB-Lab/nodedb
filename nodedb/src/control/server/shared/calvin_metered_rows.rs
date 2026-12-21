// SPDX-License-Identifier: BUSL-1.1

//! Row counts each plan of a committed Calvin write meters.

use nodedb_physical::physical_plan::PhysicalPlan;

use crate::bridge::envelope::Response;
use crate::control::server::response_shape::types::{
    PlanKind, describe_plan, plan_count_reads_reply,
};
use crate::control::server::shared::sql::staging_predicates::extract_affected_count;

/// Row counts each of `plans` meters, in plan order.
///
/// Calvin deposits one reply carrying the total affected count of the batch.
/// The first plan that reads its count from that reply meters the total.
/// Every other plan meters `None` (one unit in `meter_dispatch`). A batch
/// that answers `RETURNING` rows has no count to meter.
pub(crate) fn calvin_metered_rows(
    plans: &[&PhysicalPlan],
    apply_result: Option<&Response>,
) -> Vec<Option<u64>> {
    let reads_total: Vec<bool> = plans
        .iter()
        .map(|plan| plan_count_reads_reply(plan))
        .collect();
    let rows_answer = plans
        .iter()
        .any(|plan| matches!(describe_plan(plan), PlanKind::ReturningRows));
    let total =
        apply_result.and_then(|response| extract_affected_count(response.payload.as_bytes()));
    metered_rows(&reads_total, rows_answer, total)
}

/// Distribute `total` across `reads_total` plans when `rows_answer` is false.
fn metered_rows(reads_total: &[bool], rows_answer: bool, total: Option<u64>) -> Vec<Option<u64>> {
    let mut total = if rows_answer { None } else { total };
    reads_total
        .iter()
        .map(|reads| if *reads { total.take() } else { None })
        .collect()
}

#[cfg(test)]
#[path = "calvin_metered_rows_tests.rs"]
mod tests;
