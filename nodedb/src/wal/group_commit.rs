// SPDX-License-Identifier: BUSL-1.1

//! Leader/follower group commit for a WAL whose appends and syncs are separate steps.
//!
//! A caller appends its records first and notes the highest LSN it appended.
//! It then calls [`GroupCommit::sync_through`] with that LSN.
//! With no sync in flight, the caller becomes the leader and syncs everything appended so far.
//! With a sync in flight, the caller waits until a sync covers its LSN.
//! So concurrent callers share one sync.
//!
//! A failed sync covers a range of LSNs. Every caller whose LSN is in that range gets an error.
//! None of them reports success, even when a later sync succeeds.
//!
//! A failure stays on record only while a caller can still ask about an LSN it covers.
//! An appender notes its LSN before the WAL mutex releases, and the note ends when its sync call returns.
//! A failure below the lowest noted LSN has no one left to tell, so it is pruned.
//! Each caller asks once. A second call for a pruned LSN reads the current durable mark.

use std::collections::BTreeMap;
use std::sync::{Condvar, Mutex, MutexGuard};

/// One failed sync: the LSNs it covered and what failed.
struct FailedSync {
    from: u64,
    through: u64,
    detail: String,
}

struct GroupState {
    /// Every LSN at or below this is durable.
    synced: u64,
    /// Whether a leader is running a sync now.
    syncing: bool,
    /// The failed syncs some noted LSN can still ask about, by ascending `through`.
    failed: Vec<FailedSync>,
    /// LSNs appended and not yet answered by a sync call, with their callers.
    noted: BTreeMap<u64, u32>,
}

impl GroupState {
    /// Add a failure, merged into the last one when their ranges touch.
    ///
    /// Until a sync succeeds every failure starts at the same `from`, so a retry loop keeps one entry.
    fn push_failure(&mut self, failure: FailedSync) {
        match self.failed.last_mut() {
            Some(last) if last.through.saturating_add(1) >= failure.from => {
                last.through = last.through.max(failure.through);
                last.detail = failure.detail;
            }
            Some(_) | None => self.failed.push(failure),
        }
    }

    /// Forget every failure below the lowest noted LSN.
    fn prune_failures(&mut self) {
        let floor = self.noted.keys().next().copied().unwrap_or(u64::MAX);
        self.failed.retain(|failure| failure.through >= floor);
    }

    /// End one caller's note of `lsn`.
    fn end_note(&mut self, lsn: u64) {
        if let Some(callers) = self.noted.get_mut(&lsn) {
            *callers -= 1;
            if *callers == 0 {
                self.noted.remove(&lsn);
            }
        }
        self.prune_failures();
    }
}

/// Shared group-commit state for one WAL.
pub struct GroupCommit {
    /// The WAL's name in an error.
    engine: &'static str,
    state: Mutex<GroupState>,
    changed: Condvar,
}

/// Ends a caller's note on every exit, a panic included.
struct NotedCaller<'a> {
    commit: &'a GroupCommit,
    lsn: u64,
}

impl Drop for NotedCaller<'_> {
    fn drop(&mut self) {
        self.commit.lock().end_note(self.lsn);
    }
}

/// Clears the leader flag on every exit, a panic included, and wakes the followers.
struct LeaderTurn<'a> {
    commit: &'a GroupCommit,
}

impl Drop for LeaderTurn<'_> {
    fn drop(&mut self) {
        self.commit.lock().syncing = false;
        self.commit.changed.notify_all();
    }
}

impl GroupCommit {
    /// Start with every LSN at or below `synced` durable. `engine` names the WAL in an error.
    pub fn new(engine: &'static str, synced: u64) -> Self {
        Self {
            engine,
            state: Mutex::new(GroupState {
                synced,
                syncing: false,
                failed: Vec::new(),
                noted: BTreeMap::new(),
            }),
            changed: Condvar::new(),
        }
    }

    /// Note that `lsn` was appended and its caller will call [`Self::sync_through`] for it.
    ///
    /// The appender must call this before it releases the WAL mutex.
    /// So a failed sync that covers `lsn` stays on record until that call returns.
    pub fn note_appended(&self, lsn: u64) {
        *self.lock().noted.entry(lsn).or_insert(0) += 1;
    }

    fn lock(&self) -> MutexGuard<'_, GroupState> {
        match self.state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        }
    }

    /// Wait until `lsn` is durable.
    ///
    /// `sync` makes every appended record durable.
    /// It returns the highest LSN appended before it synced, and the sync result.
    /// The caller must hold no lock that an appender or `sync` needs.
    pub fn sync_through(
        &self,
        lsn: u64,
        sync: impl Fn() -> (u64, crate::Result<()>),
    ) -> crate::Result<()> {
        let _caller = NotedCaller { commit: self, lsn };
        let mut state = self.lock();
        // A caller with no earlier note counts as noted while it waits.
        state.noted.entry(lsn).or_insert(1);
        loop {
            if let Some(failure) = state
                .failed
                .iter()
                .find(|failure| (failure.from..=failure.through).contains(&lsn))
            {
                return Err(crate::Error::Storage {
                    engine: self.engine.into(),
                    detail: format!(
                        "{} sync failed for LSN {lsn} (failed range {}..={}): {}; check the WAL \
                         directory for a full disk or an I/O error",
                        self.engine, failure.from, failure.through, failure.detail
                    ),
                });
            }
            if state.synced >= lsn {
                return Ok(());
            }
            if state.syncing {
                state = match self.changed.wait(state) {
                    Ok(guard) => guard,
                    Err(poisoned) => poisoned.into_inner(),
                };
                continue;
            }

            // This caller leads: it syncs everything appended so far, with no group lock held.
            state.syncing = true;
            let from = state.synced.saturating_add(1);
            drop(state);
            let turn = LeaderTurn { commit: self };
            let (through, result) = sync();
            {
                let mut state = self.lock();
                match result {
                    Ok(()) => state.synced = state.synced.max(through),
                    Err(e) => {
                        tracing::error!(error = %e, engine = self.engine, from, through, "WAL sync failed");
                        state.push_failure(FailedSync {
                            from,
                            through: through.max(from),
                            detail: e.to_string(),
                        });
                    }
                }
            }
            drop(turn);
            state = self.lock();
        }
    }

    /// The highest durable LSN.
    pub fn synced(&self) -> u64 {
        self.lock().synced
    }

    /// Test support: failed sync ranges on record.
    #[cfg(test)]
    fn failures_on_record(&self) -> usize {
        self.lock().failed.len()
    }
}

#[cfg(test)]
#[path = "group_commit_tests.rs"]
mod tests;
