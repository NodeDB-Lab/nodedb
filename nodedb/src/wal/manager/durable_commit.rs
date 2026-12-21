// SPDX-License-Identifier: BUSL-1.1

//! Async group-commit durability barrier.
//!
//! WAL appends only buffer a record and return its [`Lsn`]; the fsync that makes
//! the record durable is deferred. [`WalManager::wait_durable`] is the barrier
//! the Control-Plane write path awaits after appending (and after the Data-Plane
//! apply) and before returning the client ack, so an acknowledged write is
//! guaranteed WAL-fsync-durable.
//!
//! Concurrent writers coalesce into one fsync: the first waiter becomes the
//! leader, fsyncs the shared WAL once on a blocking thread, advances
//! `durable_lsn`, and wakes every follower whose target the fsync covered. This
//! is entirely Control-Plane (Tokio) work — leadership is awaited on an async
//! mutex and the only blocking syscall runs inside `spawn_blocking`.

use std::sync::atomic::Ordering::{AcqRel, Acquire};

use super::core::WalManager;
use crate::types::Lsn;

impl WalManager {
    /// Ensure the WAL is fsync-durable through `lsn` before returning.
    ///
    /// Coalesces concurrent callers into a single group-commit fsync: the first
    /// waiter becomes the leader, fsyncs the shared WAL once, advances
    /// `durable_lsn`, and wakes all followers; followers whose `lsn` the leader's
    /// fsync covered return without their own syscall.
    ///
    /// On fsync failure `durable_lsn` is left unchanged and the error is
    /// propagated so the caller's ack fails rather than falsely reporting
    /// durability; followers are still woken so they re-attempt leadership and
    /// observe the same failure.
    pub async fn wait_durable(&self, lsn: Lsn) -> crate::Result<()> {
        let target = lsn.as_u64();

        // Fast path: already durable.
        if self.durable_lsn.load(Acquire) >= target {
            return Ok(());
        }

        loop {
            // Register for notification BEFORE re-checking `durable_lsn`. The
            // `Notified` future captures the notify state at creation, so a
            // `notify_waiters()` racing between this check and the `.await`
            // below is not lost.
            let notified = self.durable_notify.notified();
            if self.durable_lsn.load(Acquire) >= target {
                return Ok(());
            }

            match self.commit_lock.try_lock() {
                Ok(_guard) => {
                    // Re-check under leadership: a prior leader's fsync may have
                    // already covered this target.
                    if self.durable_lsn.load(Acquire) >= target {
                        return Ok(());
                    }

                    // Fsync the shared WAL on a blocking thread — the O_DIRECT
                    // `sync()` must not run inline on a Tokio worker. Read the
                    // head LSN under the same lock the sync holds so `durable_lsn`
                    // advances to exactly what the fsync made durable, never past
                    // it.
                    let wal = std::sync::Arc::clone(&self.wal);
                    let read_only = std::sync::Arc::clone(&self.read_only);
                    let read_only_detail = std::sync::Arc::clone(&self.read_only_detail);
                    let join = tokio::task::spawn_blocking(move || -> crate::Result<(u64, u64)> {
                        let mut guard = wal.lock().unwrap_or_else(|p| p.into_inner());
                        let started = std::time::Instant::now();
                        if let Err(err) = guard.sync() {
                            super::read_only::record_terminal_wal_error(
                                &read_only,
                                &read_only_detail,
                                &err,
                            );
                            return Err(crate::Error::Wal(err));
                        }
                        let fsync_us =
                            u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX);
                        // `next_lsn()` is the next LSN to assign; the highest LSN
                        // this sync made durable is one below it.
                        Ok((guard.next_lsn().saturating_sub(1), fsync_us))
                    })
                    .await;

                    let outcome = match join {
                        Ok(Ok((durable_through, fsync_us))) => {
                            self.durable_lsn.fetch_max(durable_through, AcqRel);
                            if let Some(metrics) = self.fsync_metrics.get() {
                                metrics.record_wal_fsync(fsync_us);
                            }
                            Ok(())
                        }
                        // fsync error: do NOT advance `durable_lsn`.
                        Ok(Err(e)) => Err(e),
                        Err(join_err) => Err(crate::Error::Internal {
                            detail: format!(
                                "WAL group-commit fsync task failed to join: {join_err}"
                            ),
                        }),
                    };

                    // Wake followers on every leader-exit path so a failed or
                    // panicked fsync never strands them on `notified.await`. On
                    // success `durable_lsn` was advanced first, so they observe
                    // durability; on failure they re-attempt leadership and hit
                    // the same error, failing their acks too.
                    self.durable_notify.notify_waiters();
                    return outcome;
                }
                Err(_) => {
                    // Another writer is the leader; wait for their fsync to land.
                    notified.await;
                    if self.durable_lsn.load(Acquire) >= target {
                        return Ok(());
                    }
                    // Their batch did not cover us (or their fsync failed): loop
                    // and try to lead next.
                }
            }
        }
    }
}

#[cfg(test)]
#[path = "durable_commit_tests.rs"]
mod tests;
