// SPDX-License-Identifier: BUSL-1.1

//! Retry the abandon of a session redo stream until it applies.
//!
//! A session proposes the abandon of its stream once. When that proposal
//! fails, the stream joins the store's abandon queue. A stream that opens
//! here after its abandon applied joins it too. One task per node retries
//! each queued abandon, whether or not the stream is open here.
//!
//! A node that left the stream's group forwards the abandon to the group's
//! leader. The abandon leaves the queue once the leader takes it.
//!
//! A queued abandon leaves the queue when it or the stream's final entry
//! applies. When the stream is open here, an entry of a later term of its
//! group closes the stream and removes its abandon too. The abandon of a
//! stream that never opened here outlasts every term.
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

use super::abandon_forward::{forward_to_leader, group_hosted_elsewhere};

/// How long one abandon proposal waits for its apply on this node.
const ATTEMPT_BUDGET: Duration = Duration::from_secs(5);

/// Wait before the first retry. Each later wait doubles it, up to
/// [`MAX_BACKOFF`].
const FIRST_BACKOFF: Duration = Duration::from_millis(50);

const MAX_BACKOFF: Duration = Duration::from_secs(2);

/// How an abandon proposal ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Abandoned {
    /// The abandon applied on this node, or an installed snapshot covers it.
    Here,
    /// The group's leader on another node took it. This node applies no
    /// entry of the group.
    Forwarded,
}

/// Propose the abandon of `stream` to `target`'s data group, and wait until
/// it applied on this node. A group on other nodes only gets it through its
/// leader.
pub(super) async fn propose_abandon(
    state: &SharedState,
    target: RedoEntryTarget,
    stream: RedoStreamId,
) -> crate::Result<Abandoned> {
    let entry = redo_abandon_entry(target, stream);
    let deadline = tokio::time::Instant::now() + ATTEMPT_BUDGET;
    if let Some(group_id) = group_hosted_elsewhere(state, target.vshard_id) {
        forward_to_leader(state, group_id, entry, deadline).await?;
        return Ok(Abandoned::Forwarded);
    }
    let proposer = state.async_raft_proposer()?;
    propose_replicated_entry(state, proposer, entry, deadline)
        .await
        .map(|_| Abandoned::Here)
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
            let mut backoff = FIRST_BACKOFF;
            loop {
                let Some(state) = weak.upgrade() else {
                    return;
                };
                let queued = state.redo_chunks.queued_abandons();
                failed.retain(|stream, _| queued.iter().any(|(queued, _)| queued == stream));
                for &(stream, target) in &queued {
                    tokio::select! {
                        biased;
                        _ = shutdown.wait_cancelled() => {
                            give_up(&weak, &failed);
                            return;
                        }
                        result = propose_abandon(&state, target, stream) => {
                            match result {
                                // An abandon queued for a stream that
                                // opened again since then stays.
                                Ok(Abandoned::Here) => {
                                    state.redo_chunks.settle_closed_abandon(&stream);
                                    failed.remove(&stream);
                                }
                                Ok(Abandoned::Forwarded) => {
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
