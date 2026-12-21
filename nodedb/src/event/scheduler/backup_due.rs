// SPDX-License-Identifier: BUSL-1.1

//! Due selection for scheduled backups, from the replicated schedule mark.
//!
//! The mark says through which scheduled minute a schedule is settled. The
//! node running scheduled backups compares it with the clock. Every node
//! reads the same mark, so the decision does not depend on which node made
//! the earlier runs.

use super::cron::CronExpr;

/// What the node running scheduled backups does for one schedule now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BackupStep {
    /// Back up for this scheduled unix minute, then raise the mark to it.
    Run(u64),
    /// The schedule has no mark: raise it to this unix minute, so a minute
    /// due after it runs even when another node takes over first.
    Arm(u64),
    /// Nothing is due.
    Idle,
}

/// The step for a schedule settled through `mark` at unix minute `now_min`.
///
/// With a mark, the newest matching minute above it and at or below
/// `now_min` runs. Several missed minutes collapse into that one run: a
/// backup is a full image. With no mark, only `now_min` itself can run, so a
/// new schedule never back-fills minutes before it existed.
pub fn next_step(
    mark: Option<u64>,
    now_min: u64,
    cron: &CronExpr,
    utc_offset_seconds: i32,
) -> BackupStep {
    let matches =
        |minute: u64| cron.matches_epoch_with_offset(minute.saturating_mul(60), utc_offset_seconds);
    match mark {
        None if matches(now_min) => BackupStep::Run(now_min),
        None => BackupStep::Arm(now_min),
        Some(through) => (through.saturating_add(1)..=now_min)
            .rev()
            .find(|&minute| matches(minute))
            .map_or(BackupStep::Idle, BackupStep::Run),
    }
}

#[cfg(test)]
#[path = "backup_due_tests.rs"]
mod tests;
