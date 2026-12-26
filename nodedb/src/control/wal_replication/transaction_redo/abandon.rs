// SPDX-License-Identifier: BUSL-1.1

//! Retry the abandon of a session redo stream until it applies.
//!
//! A session proposes the abandon of its stream once. When that proposal
//! fails, the stream joins the store's abandon queue. One task per node
//! retries each queued abandon, whether or not the stream is open here: a
//! first chunk that applies late, or never, changes nothing about the
//! abandon.
//!
//! A queued abandon leaves the queue when it or the stream's final entry
//! applies. When the stream is open here, an entry of a later term of its
//! group closes the stream and removes its abandon too. The abandon of a
//! stream that never opened here outlasts every term. A stream that opens
//! here only after its abandon applied closes at its group's next term. On a
//! node that left the stream's group, the abandon leaves the queue after
//! [`UNHOSTED_ATTEMPTS`].
//!
//! The task stops only at shutdown. Each queued stream still open then gets
//! a capture.

use std::collections::BTreeMap;
use std::sync::{Arc, Weak};
use std::time::Duration;

use crate::control::shutdown::{ShutdownPhase, spawn_loop};
use crate::control::state::SharedState;
use crate::control::wal_replication::encode::{RedoEntryTarget, redo_abandon_entry};
use crate::control::wal_replication::propose_replicated_entry;
use crate::wal::RedoStreamId;

/// How long one abandon proposal waits for its apply on this node.
const ATTEMPT_BUDGET: Duration = Duration::from_secs(5);

/// Wait before the first retry. Each later wait doubles it, up to
/// [`MAX_BACKOFF`].
const FIRST_BACKOFF: Duration = Duration::from_millis(50);

const MAX_BACKOFF: Duration = Duration::from_secs(2);

/// Failed attempts after which the abandon of a stream leaves the queue on a
/// node that does not host the stream's group. Such a node sees no apply, so
/// an attempt that committed reports an error too, and each one adds an entry
/// to the group's log. The backoff spreads this many over an election.
const UNHOSTED_ATTEMPTS: u32 = 10;

/// Whether this node hosts the data group `target`'s entries go to.
fn hosts_target(state: &SharedState, target: RedoEntryTarget) -> bool {
    use crate::control::security::auth_fence::cluster::{group_of_vshard, hosts_group};
    // An unknown group is no proof that the node left it.
    group_of_vshard(state, target.vshard_id.as_u32())
        .map_or(true, |group_id| hosts_group(state, group_id))
}

/// Count one more failed attempt of `stream`. Returns whether the abandon
/// leaves the queue. An attempt on a hosted group starts the count again.
fn unhosted_attempts_spent(
    attempts: &mut BTreeMap<RedoStreamId, u32>,
    stream: RedoStreamId,
    hosted: bool,
) -> bool {
    if hosted {
        attempts.remove(&stream);
        return false;
    }
    let count = attempts.entry(stream).or_default();
    *count += 1;
    *count >= UNHOSTED_ATTEMPTS
}

/// Propose the abandon of `stream` to `target`'s data group, and wait until
/// it applied on this node.
pub(super) async fn propose_abandon(
    state: &SharedState,
    target: RedoEntryTarget,
    stream: RedoStreamId,
) -> crate::Result<()> {
    let proposer = state.async_raft_proposer()?;
    let entry = redo_abandon_entry(target, stream);
    let deadline = tokio::time::Instant::now() + ATTEMPT_BUDGET;
    propose_replicated_entry(state, proposer, entry, deadline)
        .await
        .map(|_| ())
}

/// Spawn the task that retries `shared`'s queued abandons. `start_raft` calls
/// it once the async raft proposer is installed. A second call spawns
/// nothing.
pub(crate) fn spawn_redo_abandoner(shared: &Arc<SharedState>) {
    if !shared.redo_chunks.claim_abandoner() {
        tracing::warn!("redo abandoner already running; start_raft appears to have run twice");
        return;
    }
    let weak = Arc::downgrade(shared);
    let wake = shared.redo_chunks.abandon_wake();
    spawn_loop(
        &shared.loop_registry,
        &shared.shutdown,
        "redo_abandoner",
        ShutdownPhase::DrainingControlPlane,
        move |mut shutdown| async move {
            // The last error of each queued abandon that has not applied.
            let mut failed: BTreeMap<RedoStreamId, crate::Error> = BTreeMap::new();
            let mut unhosted: BTreeMap<RedoStreamId, u32> = BTreeMap::new();
            let mut backoff = FIRST_BACKOFF;
            loop {
                let Some(state) = weak.upgrade() else {
                    return;
                };
                let queued = state.redo_chunks.queued_abandons();
                failed.retain(|stream, _| queued.iter().any(|(queued, _)| queued == stream));
                unhosted.retain(|stream, _| failed.contains_key(stream));
                for &(stream, target) in &queued {
                    tokio::select! {
                        biased;
                        _ = shutdown.wait_cancelled() => {
                            give_up(&weak, &failed);
                            return;
                        }
                        result = propose_abandon(&state, target, stream) => {
                            match result {
                                Ok(()) => {
                                    state.redo_chunks.settle_abandon(&stream);
                                    failed.remove(&stream);
                                }
                                Err(error)
                                    if unhosted_attempts_spent(
                                        &mut unhosted,
                                        stream,
                                        hosts_target(&state, target),
                                    ) =>
                                {
                                    tracing::warn!(
                                        ?stream,
                                        vshard = target.vshard_id.as_u32(),
                                        %error,
                                        "redo stream abandon not retried: this node left the \
                                         stream's group; an open stream closes at the group's \
                                         next term"
                                    );
                                    state.redo_chunks.settle_abandon(&stream);
                                    failed.remove(&stream);
                                }
                                Err(error) => {
                                    tracing::debug!(
                                        ?stream,
                                        %error,
                                        "redo stream abandon did not apply; retrying"
                                    );
                                    failed.insert(stream, error);
                                }
                            }
                        }
                    }
                }
                drop(state);
                if failed.is_empty() {
                    backoff = FIRST_BACKOFF;
                    tokio::select! {
                        biased;
                        _ = shutdown.wait_cancelled() => {
                            give_up(&weak, &failed);
                            return;
                        }
                        _ = wake.notified() => {}
                    }
                } else {
                    tokio::select! {
                        biased;
                        _ = shutdown.wait_cancelled() => {
                            give_up(&weak, &failed);
                            return;
                        }
                        _ = tokio::time::sleep(backoff) => {}
                        _ = wake.notified() => {}
                    }
                    backoff = backoff.saturating_mul(2).min(MAX_BACKOFF);
                }
            }
        },
    );
}

/// Record every queued abandon whose stream is still open: no retry runs
/// after this, so the stream closes only at its group's next term.
fn give_up(state: &Weak<SharedState>, failed: &BTreeMap<RedoStreamId, crate::Error>) {
    let Some(state) = state.upgrade() else {
        return;
    };
    for abandon in state.redo_chunks.due_abandons() {
        tracing::warn!(
            stream = ?abandon.stream,
            group_id = abandon.group_id,
            term = abandon.term,
            "redo stream abandon given up at shutdown; the stream closes at its group's next term"
        );
        crate::diag::redo_abandon_given_up(&abandon, failed.get(&abandon.stream));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_node_outside_the_group_stops_retrying() {
        let stream = RedoStreamId::Session {
            vshard: 2,
            idempotency_key: 1,
        };
        let mut attempts = BTreeMap::new();
        for _ in 1..UNHOSTED_ATTEMPTS {
            assert!(!unhosted_attempts_spent(&mut attempts, stream, false));
        }
        assert!(!unhosted_attempts_spent(&mut attempts, stream, true));
        for _ in 1..UNHOSTED_ATTEMPTS {
            assert!(!unhosted_attempts_spent(&mut attempts, stream, false));
        }
        assert!(unhosted_attempts_spent(&mut attempts, stream, false));
    }
}
