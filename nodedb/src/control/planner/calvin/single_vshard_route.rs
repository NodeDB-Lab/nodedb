// SPDX-License-Identifier: BUSL-1.1

//! Whether a task set on one vShard commits through the Calvin scheduler.

use nodedb_physical::physical_task::PhysicalTask;

use crate::control::planner::calvin::{TxnDispatchPosition, is_write_plan};
use crate::control::server::shared::returning::tasks_carry_returning_contract;
use crate::control::server::shared::session::read_set::ReadSetEntry;

/// Whether a task set on one vShard commits through the scheduler at
/// `position`. Only an autocommit statement does, and only when it needs
/// what the scheduler gives:
///
/// - A zero-net settlement ships no task, so its set can hold one vShard.
///   Its `reads` still guard the balance.
/// - A task that carries a `RETURNING` contract has its list evaluated
///   before the vote, so an error in the list stores nothing.
/// - A set of several writes commits them as one transaction, so an error
///   in any of them stores none.
///
/// Each commits through the scheduler in every cross-shard mode.
pub(crate) fn single_vshard_commits_through_calvin(
    tasks: &[PhysicalTask],
    reads: &[ReadSetEntry],
    position: TxnDispatchPosition,
) -> bool {
    position == TxnDispatchPosition::Autocommit
        && (!reads.is_empty()
            || tasks_carry_returning_contract(tasks)
            || holds_several_writes(tasks))
}

/// Whether `tasks` hold more than one write. One statement's writes commit
/// together, so a set of several needs one commit for all of them.
pub(crate) fn holds_several_writes(tasks: &[PhysicalTask]) -> bool {
    tasks
        .iter()
        .filter(|task| is_write_plan(&task.plan))
        .nth(1)
        .is_some()
}

#[cfg(test)]
#[path = "single_vshard_route_tests.rs"]
mod tests;
