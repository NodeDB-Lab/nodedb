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
mod tests {
    use super::*;
    use crate::data::executor::core_loop::tests::make_request;
    use crate::types::RequestId;

    fn make_task(priority: Priority) -> ExecutionTask {
        let mut req = make_request(PhysicalPlan::Meta(MetaOp::Compact));
        req.priority = priority;
        ExecutionTask::new(req)
    }

    /// Feed one cycle's worth of all three tiers; verify drain counts match 8:4:2.
    #[test]
    fn drain_respects_ratio() {
        let mut q = PriorityQueues::new();
        for _ in 0..8 {
            q.push(make_task(Priority::Critical));
        }
        for _ in 0..4 {
            q.push(make_task(Priority::High));
        }
        for _ in 0..2 {
            q.push(make_task(Priority::Normal));
        }
        let (mut cycle, mut critical, mut high, mut low) = (0usize, 0usize, 0usize, 0usize);
        while let Some(qt) = q.pop_next(&mut cycle) {
            match qt.task.request.priority {
                Priority::Critical => critical += 1,
                Priority::High => high += 1,
                Priority::Normal | Priority::Background => low += 1,
            }
        }
        assert_eq!((critical, high, low), (8, 4, 2));
    }

    /// Push 100 Critical + 100 Normal; verify all Normal tasks drain (no starvation).
    #[test]
    fn no_permanent_starvation() {
        let mut q = PriorityQueues::new();
        for _ in 0..100 {
            q.push(make_task(Priority::Critical));
            q.push(make_task(Priority::Normal));
        }
        let (mut cycle, mut normal_drained, mut total) = (0usize, 0usize, 0usize);
        while let Some(qt) = q.pop_next(&mut cycle) {
            total += 1;
            if matches!(
                qt.task.request.priority,
                Priority::Normal | Priority::Background
            ) {
                normal_drained += 1;
            }
        }
        assert_eq!((total, normal_drained), (200, 100));
    }

    /// Verify empty-tier slot donation: Critical-only tasks drain without stalling.
    #[test]
    fn empty_tier_slot_donation() {
        let mut q = PriorityQueues::new();
        for _ in 0..16 {
            q.push(make_task(Priority::Critical));
        }
        let (mut cycle, mut drained) = (0usize, 0usize);
        while q.pop_next(&mut cycle).is_some() {
            drained += 1;
        }
        assert_eq!(drained, 16);
    }

    fn snapshot_task(id: u64) -> ExecutionTask {
        let mut task = make_task(Priority::Normal);
        task.request.request_id = RequestId::new(id);
        task.request.plan = PhysicalPlan::Meta(MetaOp::CreateTenantSnapshot {
            tenant_id: 1,
            cut_watermark: None,
            cut_capture: None,
            arrays: false,
        });
        task
    }

    fn tagged(priority: Priority, id: u64) -> ExecutionTask {
        let mut task = make_task(priority);
        task.request.request_id = RequestId::new(id);
        task
    }

    fn drain_ids(q: &mut PriorityQueues) -> Vec<u64> {
        let (mut cycle, mut ids) = (0usize, Vec::new());
        while let Some(qt) = q.pop_next(&mut cycle) {
            ids.push(qt.task.request_id().as_u64());
        }
        ids
    }

    /// Writes before a tenant snapshot run before it; writes after run after it.
    #[test]
    fn a_snapshot_is_a_barrier_across_tiers() {
        let mut q = PriorityQueues::new();
        q.push(tagged(Priority::High, 1));
        q.push(tagged(Priority::Normal, 2));
        q.push(snapshot_task(3));
        q.push(tagged(Priority::High, 4));
        q.push(tagged(Priority::Critical, 5));
        q.push(tagged(Priority::Normal, 6));

        let ids = drain_ids(&mut q);
        let at = |id: u64| ids.iter().position(|&x| x == id).expect("drained");
        assert!(
            at(1) < at(3) && at(2) < at(3),
            "earlier writes first: {ids:?}"
        );
        for later in [4, 5, 6] {
            assert!(at(3) < at(later), "later write waits: {ids:?}");
        }
        assert_eq!(ids.len(), 6);
    }

    /// `pop_front` and `peek_next` honor barriers, and `push_front` stays ahead.
    #[test]
    fn pop_front_honors_the_barrier_and_push_front_stays_ahead() {
        let mut q = PriorityQueues::new();
        q.push(tagged(Priority::Normal, 1));
        q.push(snapshot_task(2));
        q.push(tagged(Priority::Critical, 3));

        assert_eq!(q.peek_next(0).map(|t| t.request_id().as_u64()), Some(1));
        let first = q.pop_front().expect("the earlier write");
        assert_eq!(first.request_id().as_u64(), 1);
        q.push_front(first);
        let order: Vec<u64> = std::iter::from_fn(|| q.pop_front())
            .map(|t| t.request_id().as_u64())
            .collect();
        assert_eq!(order, [1, 2, 3]);
    }

    /// A cancelled snapshot releases the tasks behind it.
    #[test]
    fn a_removed_barrier_releases_later_tasks() {
        let mut q = PriorityQueues::new();
        q.push(snapshot_task(1));
        q.push(tagged(Priority::High, 2));
        let pos = q
            .iter()
            .position(|t| t.request_id().as_u64() == 1)
            .expect("queued");
        q.remove(pos);
        assert_eq!(drain_ids(&mut q), [2]);
    }

    /// `peek_next(cycle)` matches `pop_next(&mut cycle)` across all 14 slots of
    /// the 8:4:2 cycle and after wrapping back to slot 0.
    #[test]
    fn peek_next_matches_pop_next_across_full_cycle() {
        let mut q = PriorityQueues::new();
        for id in 1..=10 {
            q.push(tagged(Priority::Critical, id));
        }
        for id in 101..=106 {
            q.push(tagged(Priority::High, id));
        }
        for id in 201..=204 {
            q.push(tagged(Priority::Normal, id));
        }

        let expected: [u64; 15] = [
            1, 2, 3, 4, 5, 6, 7, 8, // slots 0..8: Critical
            101, 102, 103, 104, // slots 8..12: High
            201, 202, // slots 12..14: Low
            9,   // slot 14 wraps to Critical
        ];
        let mut cycle = 0usize;
        for want in expected {
            let peeked = q.peek_next(cycle).map(|t| t.request_id().as_u64());
            let popped = q
                .pop_next(&mut cycle)
                .map(|qt| qt.task.request_id().as_u64());
            assert_eq!(peeked, Some(want));
            assert_eq!(popped, Some(want));
        }
    }

    /// `peek_next` respects snapshot barriers regardless of `cycle` slot preference.
    #[test]
    fn peek_next_respects_barriers() {
        let mut q = PriorityQueues::new();
        q.push(tagged(Priority::Normal, 1));
        q.push(snapshot_task(2));
        q.push(tagged(Priority::Critical, 3));

        let mut cycle = 0usize;
        for want in [1, 2, 3] {
            // Even at Critical-preferred cycle slots, tasks behind the barrier wait.
            assert_eq!(
                q.peek_next(cycle).map(|t| t.request_id().as_u64()),
                Some(want)
            );
            let popped = q.pop_next(&mut cycle).expect("task");
            assert_eq!(popped.task.request_id().as_u64(), want);
        }
        assert!(q.peek_next(cycle).is_none());
    }
}
