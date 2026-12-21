// SPDX-License-Identifier: BUSL-1.1

//! Cross-node HiLo surrogate allocation. The global watermark `G` only
//! ever advances via `reserve_at_index` (replay-idempotent), driven by
//! `SurrogateReserve` Raft-apply in identical log order on every node.
//! Never exposes `alloc_one`/`alloc`.

use std::ops::RangeInclusive;
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_types::Surrogate;

use super::error::SurrogateAllocError;
use super::watermark::Watermark;

/// Cluster (Raft-HiLo) surrogate counter.
pub struct ClusterCounter {
    /// Global watermark `G`.
    watermark: Watermark,
    /// Reserved batch — next surrogate to hand out locally.
    reserved_next: AtomicU64,
    /// Reserved batch — exclusive upper bound `[start, end)`.
    reserved_end: AtomicU64,
    /// Highest metadata Raft log index already folded into `G`.
    last_reserve_index: AtomicU64,
}

impl ClusterCounter {
    pub(super) fn new(hwm: u32, reserve_index: u64) -> Self {
        Self {
            watermark: Watermark::new(hwm),
            reserved_next: AtomicU64::new(0),
            reserved_end: AtomicU64::new(0),
            last_reserve_index: AtomicU64::new(reserve_index),
        }
    }

    /// Hand out one surrogate from the reserved batch, lock-free.
    /// `None` means the batch is empty — reserve a fresh one.
    pub fn try_alloc_reserved(&self) -> Option<Surrogate> {
        let end = self.reserved_end.load(Ordering::Acquire);
        loop {
            let next = self.reserved_next.load(Ordering::Acquire);
            if next >= end {
                return None;
            }
            match self.reserved_next.compare_exchange_weak(
                next,
                next + 1,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Some(Surrogate::new(next as u32)),
                Err(_) => continue,
            }
        }
    }

    /// Hand out up to `n` contiguous surrogates from the reserved batch,
    /// lock-free, as an inclusive range. The range is shorter than `n` when
    /// the batch holds fewer. `None` means the batch is empty or `n` is 0.
    pub fn try_alloc_reserved_range(&self, n: u32) -> Option<RangeInclusive<u32>> {
        if n == 0 {
            return None;
        }
        let end = self.reserved_end.load(Ordering::Acquire);
        loop {
            let next = self.reserved_next.load(Ordering::Acquire);
            if next >= end {
                return None;
            }
            let take = (end - next).min(u64::from(n));
            match self.reserved_next.compare_exchange_weak(
                next,
                next + take,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                // `end` never exceeds `u32::MAX + 1`, so both bounds fit a u32.
                Ok(_) => return Some(next as u32..=(next + take - 1) as u32),
                Err(_) => continue,
            }
        }
    }

    /// True if the reserved batch still has capacity.
    pub fn has_reserved(&self) -> bool {
        self.reserved_next.load(Ordering::Acquire) < self.reserved_end.load(Ordering::Acquire)
    }

    /// Surrogates remaining in the reserved batch, saturating at 0.
    pub fn remaining_reserved(&self) -> u64 {
        let end = self.reserved_end.load(Ordering::Acquire);
        let next = self.reserved_next.load(Ordering::Acquire);
        end.saturating_sub(next)
    }

    /// Install a freshly-reserved `[start, end)` batch as the local pool.
    pub fn set_reserved_batch(&self, start: u32, end: u32) {
        self.reserved_end.store(u64::from(end), Ordering::Release);
        self.reserved_next
            .store(u64::from(start), Ordering::Release);
    }

    /// Deterministically advance `G` by `batch_size`, returning the
    /// carved `[start, end)` range.
    pub fn reserve_from_global(&self, batch_size: u32) -> Result<(u32, u32), SurrogateAllocError> {
        if batch_size == 0 {
            return Err(SurrogateAllocError::EmptyBatch);
        }
        let start = self.watermark.fetch_add_raw(u64::from(batch_size));
        let end = start + u64::from(batch_size);
        if end > u64::from(u32::MAX) {
            self.watermark.pin_exhausted();
            return Err(SurrogateAllocError::Exhausted);
        }
        Ok((start as u32, end as u32))
    }

    /// Advance `G` for the `SurrogateReserve` at `raft_index`, exactly
    /// once across restarts. `Ok(None)` means already applied — the
    /// caller must skip: no `G` advance, no persist, no batch install.
    pub fn reserve_at_index(
        &self,
        raft_index: u64,
        batch_size: u32,
    ) -> Result<Option<(u32, u32)>, SurrogateAllocError> {
        if raft_index <= self.last_reserve_index.load(Ordering::Acquire) {
            return Ok(None);
        }
        let (start, end) = self.reserve_from_global(batch_size)?;
        self.last_reserve_index.store(raft_index, Ordering::Release);
        Ok(Some((start, end)))
    }

    /// Highest metadata Raft log index folded into `G`.
    pub fn last_reserve_index(&self) -> u64 {
        self.last_reserve_index.load(Ordering::Acquire)
    }

    /// Highest surrogate ever issued — `0` if none yet.
    pub fn current_hwm(&self) -> u32 {
        self.watermark.current_hwm()
    }

    /// Idempotently raise the high-watermark to at least `new_hwm`, and
    /// retire every surrogate at or below it the reserved batch has not
    /// handed out yet. A surrogate at or below `new_hwm` can be bound
    /// elsewhere, by a restore, so this node never issues it.
    pub fn restore_hwm(&self, new_hwm: u32) {
        self.watermark.restore(new_hwm);
        let floor = u64::from(new_hwm) + 1;
        let mut next = self.reserved_next.load(Ordering::Acquire);
        while next < floor {
            match self.reserved_next.compare_exchange_weak(
                next,
                floor,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => break,
                Err(actual) => next = actual,
            }
        }
    }
}

#[cfg(test)]
#[path = "cluster_tests.rs"]
mod tests;
