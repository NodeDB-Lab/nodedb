// SPDX-License-Identifier: BUSL-1.1

//! Backoff retry queue for failed deferred actions.
//!
//! One entry is one action, keyed by [`ActionKey`]. Re-enqueuing an action
//! already in the queue updates that entry instead of adding a second: a
//! duplicate would retry the same action twice per round and double every
//! side effect it has.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

use tracing::{debug, warn};

use super::record::{ActionKey, FailedAction};
use super::store::ActionStore;

/// Attempts allowed before an action goes to the DLQ.
const DEFAULT_MAX_RETRIES: u32 = 5;

/// First backoff delay. Doubles per attempt: 100, 200, 400, 800, 1600ms.
const BASE_BACKOFF: Duration = Duration::from_millis(100);

/// Ceiling on the backoff delay.
const MAX_BACKOFF: Duration = Duration::from_secs(10);

/// One queued action and when it next becomes due.
struct QueuedAction {
    action: FailedAction,
    next_retry_at: Instant,
}

/// Where a queue keeps its pending actions across restarts.
enum Durability {
    /// Nothing is kept; the queue lives only as long as the process.
    None,
    /// A store file that has not been opened yet.
    ///
    /// Almost every node runs with no failed actions at all, and opening a
    /// redb database per core costs real time on the startup path that
    /// readiness is measured against. The file is created the first time an
    /// action actually needs keeping.
    Deferred { data_dir: PathBuf, core_id: usize },
    /// An open store.
    Open(Box<ActionStore>),
}

/// Retry queue for deferred actions, durable when opened with a store.
pub struct ActionRetryQueue {
    queue: VecDeque<QueuedAction>,
    max_retries: u32,
    durability: Durability,
}

impl ActionRetryQueue {
    /// Open a durable queue under `data_dir`, restoring anything a previous
    /// run left pending.
    ///
    /// Restored actions are due immediately: the backoff they were waiting out
    /// was a live-process timer, and the restart already spent at least that
    /// long.
    pub fn open(data_dir: &Path, core_id: usize) -> crate::Result<Self> {
        let store = ActionStore::open(data_dir, core_id)?;
        let pending = store.load_all()?;
        let now = Instant::now();
        let queue = pending
            .into_iter()
            .map(|action| QueuedAction {
                action,
                next_retry_at: now,
            })
            .collect();
        Ok(Self {
            queue,
            max_retries: DEFAULT_MAX_RETRIES,
            durability: Durability::Open(Box::new(store)),
        })
    }

    /// Open a durable queue for one consumer core, falling back to an
    /// in-memory queue when the node has no data directory.
    ///
    /// A node with no data directory keeps nothing else across restarts
    /// either, so a durable action queue there would outlive the data its
    /// actions target.
    pub fn for_core(data_dir: &Path, core_id: usize) -> Self {
        if data_dir.as_os_str().is_empty() {
            return Self::in_memory();
        }
        // Only pay for opening the store when a previous run left actions in
        // it. With no file there is nothing to restore, and creating one now
        // would put a redb database creation per core on the startup path for
        // a queue that is almost always empty.
        if !ActionStore::path_for(data_dir, core_id).exists() {
            return Self {
                queue: VecDeque::new(),
                max_retries: DEFAULT_MAX_RETRIES,
                durability: Durability::Deferred {
                    data_dir: data_dir.to_path_buf(),
                    core_id,
                },
            };
        }
        match Self::open(data_dir, core_id) {
            Ok(queue) => queue,
            Err(e) => {
                warn!(
                    core_id,
                    error = %e,
                    "opening the durable action retry queue failed; \
                     retries for this core will not survive a restart"
                );
                Self::in_memory()
            }
        }
    }

    /// A queue that keeps nothing across restarts. For tests and for nodes
    /// running without an Event Plane data directory.
    pub fn in_memory() -> Self {
        Self {
            queue: VecDeque::new(),
            max_retries: DEFAULT_MAX_RETRIES,
            durability: Durability::None,
        }
    }

    /// A consistent image of the durable store, or `None` when this core has
    /// never kept an action and so has no store file.
    pub fn store_image(&self) -> crate::Result<Option<Vec<u8>>> {
        match &self.durability {
            Durability::Open(store) => store.image().map(Some),
            Durability::None | Durability::Deferred { .. } => Ok(None),
        }
    }

    /// The store, opening it now if this is the first action worth keeping.
    fn store(&mut self) -> Option<&ActionStore> {
        if let Durability::Deferred { data_dir, core_id } = &self.durability {
            let (data_dir, core_id) = (data_dir.clone(), *core_id);
            self.durability = match ActionStore::open(&data_dir, core_id) {
                Ok(store) => Durability::Open(Box::new(store)),
                Err(e) => {
                    warn!(
                        core_id,
                        error = %e,
                        "opening the durable action retry queue failed; \
                         retries for this core will not survive a restart"
                    );
                    Durability::None
                }
            };
        }
        match &self.durability {
            Durability::Open(store) => Some(store),
            Durability::None | Durability::Deferred { .. } => None,
        }
    }

    /// Queue an action for retry, counting this failure as an attempt.
    ///
    /// An action already queued under the same key replaces the queued entry
    /// rather than joining it.
    ///
    /// Returns `true` when the action's durable store holds it. On `false` it
    /// retries from memory only, and a restart loses it.
    pub fn enqueue(&mut self, mut action: FailedAction) -> bool {
        action.attempts = action.attempts.saturating_add(1);
        let backoff = compute_backoff(action.attempts);
        let next_retry_at = Instant::now() + backoff;

        debug!(
            owner = %action.owner(),
            collection = %action.context.collection,
            attempt = action.attempts,
            backoff_ms = backoff.as_millis(),
            "deferred action queued for retry"
        );

        let durable = match self.store() {
            Some(store) => match store.put(&action) {
                Ok(_) => true,
                Err(e) => {
                    // The action still retries from memory this run; only a
                    // restart loses it. Report rather than drop the retry.
                    warn!(owner = %action.owner(), error = %e, "persist pending action failed");
                    false
                }
            },
            None => false,
        };

        self.hold(action, next_retry_at);
        durable
    }

    /// Keep `action` in memory, replacing a queued entry with the same key.
    fn hold(&mut self, action: FailedAction, next_retry_at: Instant) {
        if let Some(existing) = self
            .queue
            .iter_mut()
            .find(|queued| queued.action.key == action.key)
        {
            existing.action = action;
            existing.next_retry_at = next_retry_at;
            return;
        }

        self.queue.push_back(QueuedAction {
            action,
            next_retry_at,
        });
    }

    /// Take every action whose backoff has elapsed.
    ///
    /// Returns `(ready_to_retry, exhausted)`. An exhausted action has spent
    /// its attempts and belongs in the DLQ. It stays in the durable set until
    /// the caller calls [`Self::complete`] after the DLQ accepts it, so a
    /// crash in between re-offers it to the DLQ after the restart. When the
    /// DLQ refuses it, the caller hands it back with [`Self::hold_exhausted`].
    pub fn drain_due(&mut self) -> (Vec<FailedAction>, Vec<FailedAction>) {
        let now = Instant::now();
        let mut ready = Vec::new();
        let mut exhausted = Vec::new();

        // Backoffs differ per action, so the queue is not ordered by due
        // time. Every entry is checked, and entries not yet due keep their
        // order.
        let (due, waiting): (VecDeque<_>, VecDeque<_>) = std::mem::take(&mut self.queue)
            .into_iter()
            .partition(|q| q.next_retry_at <= now);
        self.queue = waiting;

        for queued in due {
            if queued.action.attempts >= self.max_retries {
                warn!(
                    owner = %queued.action.owner(),
                    collection = %queued.action.context.collection,
                    attempts = queued.action.attempts,
                    "deferred action exhausted its retries, routing to DLQ"
                );
                exhausted.push(queued.action);
            } else {
                ready.push(queued.action);
            }
        }

        (ready, exhausted)
    }

    /// Keep an exhausted action the DLQ refused. The attempt count is not
    /// changed, so the action drains as exhausted again after `MAX_BACKOFF`
    /// and is offered to the DLQ once more. The durable set still holds it.
    pub fn hold_exhausted(&mut self, action: FailedAction) {
        self.hold(action, Instant::now() + MAX_BACKOFF);
    }

    /// Drop an action from the durable set once it has run to completion or
    /// the DLQ has accepted it.
    ///
    /// A crash before this lands replays the action, which is what makes the
    /// delivery guarantee at-least-once rather than at-most-once.
    pub fn complete(&mut self, key: &ActionKey) {
        self.forget(key);
    }

    fn forget(&mut self, key: &ActionKey) {
        // Never opens the store: with nothing kept there is nothing to forget.
        if let Durability::Open(store) = &self.durability
            && let Err(e) = store.remove(key)
        {
            warn!(error = %e, "removing completed action from the durable set failed");
        }
    }

    /// Take every queued action, due or not. For an in-memory queue whose
    /// owner keeps the retry state elsewhere: the trigger action lane
    /// collects one event's failures in one.
    pub fn take_all(&mut self) -> Vec<FailedAction> {
        std::mem::take(&mut self.queue)
            .into_iter()
            .map(|queued| queued.action)
            .collect()
    }

    /// Actions currently awaiting retry.
    pub fn len(&self) -> usize {
        self.queue.len()
    }

    pub fn is_empty(&self) -> bool {
        self.queue.is_empty()
    }

    /// Time until the next action is due, or `None` when the queue is empty.
    pub fn next_retry_delay(&self) -> Option<Duration> {
        self.queue
            .iter()
            .map(|queued| queued.next_retry_at)
            .min()
            .map(|at| at.saturating_duration_since(Instant::now()))
    }
}

impl Default for ActionRetryQueue {
    fn default() -> Self {
        Self::in_memory()
    }
}

/// Exponential backoff: `BASE_BACKOFF * 2^(attempt-1)`, capped.
fn compute_backoff(attempt: u32) -> Duration {
    let multiplier = 1u64 << (attempt.saturating_sub(1).min(20));
    BASE_BACKOFF
        .saturating_mul(multiplier as u32)
        .min(MAX_BACKOFF)
}

#[cfg(test)]
#[path = "queue_tests.rs"]
mod tests;
