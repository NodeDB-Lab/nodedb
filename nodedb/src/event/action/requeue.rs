// SPDX-License-Identifier: BUSL-1.1

//! Handing an action back to the Event Plane after it reached the DLQ.
//!
//! An action in the DLQ has spent its attempts. Putting it back is an operator
//! decision — the condition that failed it, a dropped collection or an offline
//! shard, is fixed outside the database. The operator's statement runs on the
//! Control Plane, and the action must run on the consumer that owns its
//! vShard, so it is left here and collected by that consumer on its next
//! retry poll.

use std::sync::Mutex;

use super::capture::RetryStoreCaptures;
use super::record::FailedAction;

/// An action sent back for another attempt, and the DLQ entry that keeps it
/// until the retry queue durably holds it.
#[derive(Debug)]
pub struct RequeuedAction {
    pub action: FailedAction,
    pub dlq_entry: u64,
}

/// Actions an operator has sent back for another attempt, parked per consumer
/// core, and the retry store capture requests each consumer answers.
///
/// Bounded per core: an operator requeueing faster than the Event Plane drains
/// must be refused rather than allowed to grow the inbox without limit.
pub struct ActionRequeueInbox {
    per_core: Vec<Mutex<Vec<RequeuedAction>>>,
    capacity_per_core: usize,
    retry_captures: RetryStoreCaptures,
}

/// Default depth of one core's inbox. Requeue is a manual operation; a
/// backlog this deep already means the operator is queueing faster than the
/// Event Plane can retry.
const DEFAULT_CAPACITY_PER_CORE: usize = 1024;

/// Why a requeue was refused.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RequeueError {
    #[error("this node runs no event consumers, so there is nothing to requeue onto")]
    NoConsumers,

    #[error("the requeue inbox for core {core_id} is full ({capacity} actions awaiting pickup)")]
    InboxFull { core_id: usize, capacity: usize },
}

impl ActionRequeueInbox {
    /// One inbox per consumer core.
    pub fn for_cores(num_cores: usize) -> Self {
        Self {
            per_core: (0..num_cores).map(|_| Mutex::new(Vec::new())).collect(),
            capacity_per_core: DEFAULT_CAPACITY_PER_CORE,
            retry_captures: RetryStoreCaptures::for_cores(num_cores),
        }
    }

    /// The retry store capture requests, one slot list per consumer core.
    pub fn retry_captures(&self) -> &RetryStoreCaptures {
        &self.retry_captures
    }

    /// The consumer that owns `vshard_id`.
    ///
    /// The same `vshard_id % num_cores` mapping the Data Plane and WAL replay
    /// use, so a requeued action lands on the consumer that saw its source
    /// write.
    fn core_of(&self, vshard_id: u32) -> Option<usize> {
        let cores = self.per_core.len();
        if cores == 0 {
            return None;
        }
        Some(vshard_id as usize % cores)
    }

    /// Park an action for the consumer that owns its source vShard.
    ///
    /// The attempt count is reset: an operator requeue is a fresh decision
    /// that the action can now succeed, so it gets a full budget rather than
    /// the exhausted one that put it in the DLQ.
    pub fn submit(&self, mut action: FailedAction, dlq_entry: u64) -> Result<usize, RequeueError> {
        let core_id = self
            .core_of(action.key.source_vshard)
            .ok_or(RequeueError::NoConsumers)?;
        action.attempts = 0;

        let mut inbox = self.per_core[core_id]
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        if inbox.len() >= self.capacity_per_core {
            return Err(RequeueError::InboxFull {
                core_id,
                capacity: self.capacity_per_core,
            });
        }
        inbox.push(RequeuedAction { action, dlq_entry });
        Ok(core_id)
    }

    /// Take everything parked for `core_id`. Empty for an unknown core.
    pub fn take_for_core(&self, core_id: usize) -> Vec<RequeuedAction> {
        match self.per_core.get(core_id) {
            Some(inbox) => {
                std::mem::take(&mut *inbox.lock().unwrap_or_else(|poison| poison.into_inner()))
            }
            None => Vec::new(),
        }
    }

    /// Whether `core_id` has anything awaiting pickup.
    pub fn has_work_for(&self, core_id: usize) -> bool {
        self.per_core.get(core_id).is_some_and(|inbox| {
            !inbox
                .lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .is_empty()
        })
    }

    /// Actions awaiting pickup across every core.
    pub fn pending(&self) -> usize {
        self.per_core
            .iter()
            .map(|inbox| {
                inbox
                    .lock()
                    .unwrap_or_else(|poison| poison.into_inner())
                    .len()
            })
            .sum()
    }
}

#[cfg(test)]
#[path = "requeue_tests.rs"]
mod tests;
