// SPDX-License-Identifier: BUSL-1.1

//! Three-tier priority task queue for the Data Plane core loop.
//!
//! Tiers and 14-slot drain budgets: Critical (`Critical`, 8), High (`High`, 4),
//! Low (`Normal` / `Background`, 2). Empty or barrier-blocked tiers donate
//! unused slots to the next tier in `tier_order(cycle)` so lower-priority work
//! never starves under sustained Critical load.
//!
//! **Snapshot barriers.** Each task carries a monotonic arrival sequence on
//! this core. A tenant snapshot barrier runs only after every earlier task
//! across all tiers, and later tasks in all tiers wait until it runs.

use std::collections::VecDeque;
use std::time::Instant;

use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};

use crate::bridge::envelope::Priority;
use crate::data::executor::task::ExecutionTask;

/// Drain budget per tier per cycle (8 Critical : 4 High : 2 Low).
const BUDGET_CRITICAL: usize = 8;
const BUDGET_HIGH: usize = 4;
const BUDGET_LOW: usize = 2;

/// Initial arrival sequence; tasks pushed to the front decrement below this.
const FIRST_SEQUENCE: u64 = 1 << 62;

/// A task held in the priority queue alongside its enqueue timestamp.
pub struct QueuedTask {
    pub task: ExecutionTask,
    /// Enqueue timestamp for `IoMetrics` wait-latency accounting.
    pub enqueued_at: Instant,
    /// Arrival sequence on this core; each tier holds rising sequences.
    seq: u64,
}

impl QueuedTask {
    fn new(task: ExecutionTask, seq: u64) -> Self {
        Self {
            task,
            enqueued_at: Instant::now(),
            seq,
        }
    }
}

fn is_barrier(task: &ExecutionTask) -> bool {
    matches!(
        task.request.plan,
        PhysicalPlan::Meta(MetaOp::CreateTenantSnapshot { .. })
    )
}

#[derive(Clone, Copy)]
enum Tier {
    Critical,
    High,
    Low,
}

impl Tier {
    fn of(task: &ExecutionTask) -> Self {
        match task.request.priority {
            Priority::Critical => Self::Critical,
            Priority::High => Self::High,
            Priority::Normal | Priority::Background => Self::Low,
        }
    }
}

/// Three-tier bounded-ratio priority queue (`!Send`, single Data Plane core).
pub struct PriorityQueues {
    critical: VecDeque<QueuedTask>,
    high: VecDeque<QueuedTask>,
    low: VecDeque<QueuedTask>,
    next_seq: u64,
    barriers: VecDeque<u64>,
}

impl PriorityQueues {
    /// Create empty queues.
    pub fn new() -> Self {
        Self {
            critical: VecDeque::new(),
            high: VecDeque::new(),
            low: VecDeque::new(),
            next_seq: FIRST_SEQUENCE,
            barriers: VecDeque::new(),
        }
    }

    fn tier(&self, tier: Tier) -> &VecDeque<QueuedTask> {
        match tier {
            Tier::Critical => &self.critical,
            Tier::High => &self.high,
            Tier::Low => &self.low,
        }
    }

    fn tier_mut(&mut self, tier: Tier) -> &mut VecDeque<QueuedTask> {
        match tier {
            Tier::Critical => &mut self.critical,
            Tier::High => &mut self.high,
            Tier::Low => &mut self.low,
        }
    }

    /// Whether the front task of `tier` can run now. Before the first queued
    /// barrier every task can. The barrier itself can once no task that
    /// arrived before it is queued. A task after it cannot.
    fn front_runs(&self, tier: Tier) -> bool {
        let Some(front) = self.tier(tier).front() else {
            return false;
        };
        let Some(&barrier) = self.barriers.front() else {
            return true;
        };
        if front.seq < barrier {
            return true;
        }
        front.seq == barrier
            && [Tier::Critical, Tier::High, Tier::Low]
                .iter()
                .all(|&other| self.tier(other).front().is_none_or(|t| t.seq >= barrier))
    }

    /// Pop the front task of `tier` when it can run.
    fn pop_tier(&mut self, tier: Tier) -> Option<QueuedTask> {
        if !self.front_runs(tier) {
            return None;
        }
        let queued = self.tier_mut(tier).pop_front()?;
        if self.barriers.front() == Some(&queued.seq) {
            self.barriers.pop_front();
        }
        Some(queued)
    }

    fn lowest_seq(&self) -> u64 {
        [Tier::Critical, Tier::High, Tier::Low]
            .into_iter()
            .filter_map(|tier| self.tier(tier).front().map(|t| t.seq))
            .min()
            .unwrap_or(self.next_seq)
    }

    fn tier_order(cycle: usize) -> [Tier; 3] {
        const CYCLE_LEN: usize = BUDGET_CRITICAL + BUDGET_HIGH + BUDGET_LOW;
        let pos = cycle % CYCLE_LEN;
        if pos < BUDGET_CRITICAL {
            [Tier::Critical, Tier::High, Tier::Low]
        } else if pos < BUDGET_CRITICAL + BUDGET_HIGH {
            [Tier::High, Tier::Critical, Tier::Low]
        } else {
            [Tier::Low, Tier::High, Tier::Critical]
        }
    }

    /// Queue `queued` on its tier: at the back when `front` is false.
    fn insert_queued(&mut self, queued: QueuedTask, front: bool) {
        let tier = Tier::of(&queued.task);
        if is_barrier(&queued.task) {
            if front {
                self.barriers.push_front(queued.seq);
            } else {
                self.barriers.push_back(queued.seq);
            }
        }
        if front {
            self.tier_mut(tier).push_front(queued);
        } else {
            self.tier_mut(tier).push_back(queued);
        }
    }

    /// Enqueue a task at the appropriate tier.
    pub fn push(&mut self, task: ExecutionTask) {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.insert_queued(QueuedTask::new(task, seq), false);
    }

    /// Total tasks across all tiers.
    pub fn len(&self) -> usize {
        self.critical.len() + self.high.len() + self.low.len()
    }

    /// `true` if all tiers are empty.
    pub fn is_empty(&self) -> bool {
        self.critical.is_empty() && self.high.is_empty() && self.low.is_empty()
    }

    /// Pending count for the Critical tier.
    pub fn critical_len(&self) -> usize {
        self.critical.len()
    }

    /// Pending count for the High tier.
    pub fn high_len(&self) -> usize {
        self.high.len()
    }

    /// Pending count for the Low tier.
    pub fn low_len(&self) -> usize {
        self.low.len()
    }

    /// Peek at the next runnable task according to the 8:4:2 drain ratio at
    /// `cycle`, without removing it or advancing `cycle`.
    pub fn peek_next(&self, cycle: usize) -> Option<&ExecutionTask> {
        Self::tier_order(cycle)
            .into_iter()
            .find(|&tier| self.front_runs(tier))
            .and_then(|tier| self.tier(tier).front())
            .map(|qt| &qt.task)
    }

    /// Remove and return the highest-priority task that can run, without
    /// applying the drain ratio.
    ///
    /// Used only by fail-stop drain when refusing all queued tasks.
    pub fn pop_front(&mut self) -> Option<ExecutionTask> {
        self.pop_tier(Tier::Critical)
            .or_else(|| self.pop_tier(Tier::High))
            .or_else(|| self.pop_tier(Tier::Low))
            .map(|qt| qt.task)
    }

    /// Iterate over all tasks across all tiers in priority order (Critical → High → Low).
    ///
    /// Used by the cancel handler to locate a task by request ID.
    pub fn iter(&self) -> impl Iterator<Item = &ExecutionTask> {
        self.critical
            .iter()
            .chain(self.high.iter())
            .chain(self.low.iter())
            .map(|qt| &qt.task)
    }

    /// Remove the task at `pos` (position in priority order: Critical first, then High, then Low).
    ///
    /// Used by the cancel handler after `iter().position(...)`.
    pub fn remove(&mut self, pos: usize) {
        let crit_len = self.critical.len();
        let high_len = self.high.len();
        let removed = if pos < crit_len {
            self.critical.remove(pos)
        } else if pos < crit_len + high_len {
            self.high.remove(pos - crit_len)
        } else {
            self.low.remove(pos - crit_len - high_len)
        };
        if let Some(removed) = removed {
            self.barriers.retain(|&seq| seq != removed.seq);
        }
    }

    /// Push a task back to the front of its tier ahead of every queued task and barrier.
    pub fn push_front(&mut self, task: ExecutionTask) {
        let seq = self.lowest_seq() - 1;
        self.insert_queued(QueuedTask::new(task, seq), true);
    }

    /// Push a previously popped `QueuedTask` back to the front of its tier,
    /// preserving its original `enqueued_at` timestamp.
    pub fn push_front_queued(&mut self, mut queued: QueuedTask) {
        queued.seq = self.lowest_seq() - 1;
        self.insert_queued(queued, true);
    }

    /// Pop the next runnable task according to the 8:4:2 drain ratio.
    ///
    /// Empty tiers and tiers blocked behind a barrier donate their slots to the
    /// next tier in `tier_order(*cycle)`. Advances `cycle` when a task is popped.
    pub fn pop_next(&mut self, cycle: &mut usize) -> Option<QueuedTask> {
        let task = Self::tier_order(*cycle)
            .into_iter()
            .find_map(|tier| self.pop_tier(tier));

        if task.is_some() {
            *cycle = cycle.wrapping_add(1);
        }

        task
    }
}

impl Default for PriorityQueues {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[path = "priority_queues_tests.rs"]
mod tests;
