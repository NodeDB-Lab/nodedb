// SPDX-License-Identifier: BUSL-1.1

//! Helper wrapper for maintenance-task budget enforcement.
//!
//! `with_budget` gates a maintenance function behind
//! [`MaintenanceBudgetTracker::try_acquire`]. When the database is over its
//! per-minute CPU budget the function is not called and
//! [`MaintenanceOutcome::Deferred`] is returned; otherwise the function runs
//! and the result is wrapped in [`MaintenanceOutcome::Ran`].

use std::sync::Arc;

use nodedb_types::DatabaseId;

use super::budget::MaintenanceBudgetTracker;

/// Result of a budgeted maintenance call.
#[derive(Debug)]
pub enum MaintenanceOutcome<R> {
    /// The task ran and produced `R`.
    Ran(R),
    /// The database exceeded its per-minute CPU budget; the task was skipped.
    Deferred,
}

impl<R> MaintenanceOutcome<R> {
    /// Returns `true` if the task ran.
    pub fn ran(&self) -> bool {
        matches!(self, Self::Ran(_))
    }

    /// Returns `true` if the task was deferred due to budget exhaustion.
    pub fn deferred(&self) -> bool {
        matches!(self, Self::Deferred)
    }
}

/// Run `work_fn` only if `db` has CPU budget remaining.
///
/// `estimated_secs` is the caller's rough estimate of task duration. The lease
/// reserves it until the task ends, then records the actual elapsed time in its
/// place. An estimate of 0 reserves nothing, so tasks that start together on one
/// database can all pass on the same remaining budget.
///
/// Returns [`MaintenanceOutcome::Deferred`] without calling `work_fn` when the
/// database is over its budget for the current 60-second window.
pub fn with_budget<R, F>(
    tracker: &Arc<MaintenanceBudgetTracker>,
    db: DatabaseId,
    estimated_secs: f64,
    work_fn: F,
) -> MaintenanceOutcome<R>
where
    F: FnOnce() -> R,
{
    match tracker.try_acquire(db, estimated_secs) {
        None => MaintenanceOutcome::Deferred,
        Some(_lease) => {
            // `_lease` is alive for the duration of `work_fn`; drop records
            // actual elapsed time back into the window.
            let result = work_fn();
            MaintenanceOutcome::Ran(result)
        }
    }
}

/// [`with_budget`] for async work: awaits `work` only if `db` has CPU budget
/// remaining. The lease covers the whole await.
pub async fn with_budget_async<R, Fut>(
    tracker: &Arc<MaintenanceBudgetTracker>,
    db: DatabaseId,
    estimated_secs: f64,
    work: Fut,
) -> MaintenanceOutcome<R>
where
    Fut: std::future::Future<Output = R>,
{
    match tracker.try_acquire(db, estimated_secs) {
        None => MaintenanceOutcome::Deferred,
        Some(_lease) => MaintenanceOutcome::Ran(work.await),
    }
}

#[cfg(test)]
#[path = "wrapper_tests.rs"]
mod tests;
