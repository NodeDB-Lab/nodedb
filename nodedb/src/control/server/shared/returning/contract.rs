// SPDX-License-Identifier: BUSL-1.1

//! Whether a write carries a `RETURNING` contract.
//!
//! The planner puts the full response list in a plan's spec when the write
//! evaluates `RETURNING` before its source commits. A plan with that list
//! carries a contract: a Calvin submit stamps it, and the participant
//! evaluates the list before it votes.

use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_physical::physical_task::PhysicalTask;

/// Whether `plan` carries a `RETURNING` contract: its spec holds the full
/// list the precommit evaluation runs.
pub fn plan_carries_returning_contract(plan: &PhysicalPlan) -> bool {
    plan.returning_target()
        .is_some_and(|(_, spec)| spec.precommit.is_some())
}

/// Whether any task of `tasks` carries a `RETURNING` contract.
pub fn tasks_carry_returning_contract(tasks: &[PhysicalTask]) -> bool {
    tasks
        .iter()
        .any(|task| plan_carries_returning_contract(&task.plan))
}

#[cfg(test)]
#[path = "contract_tests.rs"]
mod tests;
