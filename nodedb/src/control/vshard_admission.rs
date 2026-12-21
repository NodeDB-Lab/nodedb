// SPDX-License-Identifier: BUSL-1.1

//! Bounded, cancellation-safe serialization for Control-Plane vShard admission.
//!
//! Each vShard has one slot. A write holds it while it proposes: until the
//! group's leader holds the entry in its log. The slot records where the
//! entry landed, and the write waits for this node's apply after it lets the
//! slot go. So the writes of one vShard enter the log in admission order,
//! and several of them wait for their applies at once. A queue place, held
//! from admission through the apply, bounds the vShard's writes in flight.
//!
//! A CRDT admission holds the slot across its preview and its fenced apply.
//! Before it previews, it waits for this node's apply through the last entry
//! the slot recorded and through the group's commit index, so the preview
//! reads every earlier admitted write.

use std::future::Future;
use std::sync::Arc;

use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};

use crate::control::state::SharedState;
use crate::control::wal_replication::{
    AsyncRaftProposer, AsyncRaftSubmit, ProposedAt, ProposedWrite,
};
use crate::types::VShardId;

/// Maximum active plus waiting admissions for one vShard.
pub const VSHARD_ADMISSION_CAPACITY: usize = 64;

struct VShardAdmissionSlot {
    active: Mutex<SlotState>,
    capacity: Arc<Semaphore>,
}

/// What a vShard's slot remembers across admissions.
#[derive(Debug, Default)]
struct SlotState {
    /// Where the last write proposed through the slot landed.
    last_proposed: Option<ProposedAt>,
}

/// Serializes admission work independently for every valid vShard.
///
/// Capacity is acquired before waiting for the fair Tokio mutex. Both the
/// owned semaphore permit and mutex guard are held only by the returned future,
/// so cancellation, error, and unwinding release them through RAII.
pub struct VShardAdmissionSequencer {
    slots: Vec<VShardAdmissionSlot>,
    capacity: usize,
}

impl VShardAdmissionSequencer {
    /// Build the production sequencer with the configured admission bound.
    pub fn new() -> Self {
        Self::with_capacity(VSHARD_ADMISSION_CAPACITY)
    }

    fn with_capacity(capacity: usize) -> Self {
        let slots = (0..VShardId::COUNT)
            .map(|_| VShardAdmissionSlot {
                active: Mutex::new(SlotState::default()),
                capacity: Arc::new(Semaphore::new(capacity)),
            })
            .collect();
        Self { slots, capacity }
    }

    fn slot(&self, vshard_id: VShardId) -> crate::Result<&VShardAdmissionSlot> {
        let index = usize::try_from(vshard_id.as_u32()).map_err(|_| crate::Error::Internal {
            detail: format!("vShard admission index does not fit usize: {vshard_id}"),
        })?;
        self.slots.get(index).ok_or_else(|| crate::Error::Internal {
            detail: format!("vShard admission index out of range: {vshard_id}"),
        })
    }

    /// Run one admission operation after bounded, per-vShard serialization.
    ///
    /// `operation` is a factory so its future is not created before the active
    /// slot has been acquired. The Tokio mutex's FIFO fairness preserves start
    /// order among admitted waiters for a single vShard.
    pub async fn run<T, F, Fut>(&self, vshard_id: VShardId, operation: F) -> crate::Result<T>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = crate::Result<T>>,
    {
        self.run_after_proposed(vshard_id, |_| operation()).await
    }

    /// Run one admission operation like [`Self::run`], handing it where the
    /// last write proposed through the slot landed. An operation that reads
    /// local state waits for this node's apply through it first.
    pub async fn run_after_proposed<T, F, Fut>(
        &self,
        vshard_id: VShardId,
        operation: F,
    ) -> crate::Result<T>
    where
        F: FnOnce(Option<ProposedAt>) -> Fut,
        Fut: Future<Output = crate::Result<T>>,
    {
        let slot = self.slot(vshard_id)?;
        let _queued = self.reserve(slot, vshard_id)?;
        let active = slot.active.lock().await;
        operation(active.last_proposed).await
    }

    /// Propose one write through the vShard's slot, waiting in the queue
    /// only until `deadline`.
    ///
    /// The slot is held across `submit` only: until the leader holds the
    /// entry. The slot records where it landed. The returned queue place
    /// stays taken until the caller drops it after the apply, so the
    /// vShard's writes in flight stay bounded.
    ///
    /// A queued write still waiting at `deadline` leaves the queue and
    /// returns [`crate::Error::DeadlineExceeded`]. Its `submit` is never
    /// called. Waiters behind it keep their order. `timeout_at` polls the
    /// lock before the timer, so a lock granted in the same poll the deadline
    /// fires wins, and a lock future dropped on timeout hands its turn to the
    /// next waiter. So each write either proposes once or leaves unproposed.
    pub async fn propose_until<F, Fut>(
        &self,
        vshard_id: VShardId,
        deadline: tokio::time::Instant,
        submit: F,
    ) -> crate::Result<(ProposedWrite, OwnedSemaphorePermit)>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = crate::Result<ProposedWrite>>,
    {
        let slot = self.slot(vshard_id)?;
        let queued = self.reserve(slot, vshard_id)?;
        let mut active = tokio::time::timeout_at(deadline, slot.active.lock())
            .await
            .map_err(|_| {
                tracing::warn!(
                    vshard_id = vshard_id.as_u32(),
                    "a write waited for its vShard's admission slot until its deadline"
                );
                crate::Error::DeadlineExceeded {
                    request_id: crate::types::RequestId::new(0),
                }
            })?;
        let proposed = submit().await?;
        if proposed.at.is_some() {
            active.last_proposed = proposed.at;
        }
        Ok((proposed, queued))
    }

    /// Take one of the vShard's queue places, or fail at once when all are
    /// taken.
    fn reserve(
        &self,
        slot: &VShardAdmissionSlot,
        vshard_id: VShardId,
    ) -> crate::Result<tokio::sync::OwnedSemaphorePermit> {
        Arc::clone(&slot.capacity).try_acquire_owned().map_err(|_| {
            crate::Error::VShardAdmissionCapacityExceeded {
                vshard_id,
                capacity: self.capacity,
            }
        })
    }
}

impl Default for VShardAdmissionSequencer {
    fn default() -> Self {
        Self::new()
    }
}

/// Install raw and admission-sequenced proposal handles, both built from
/// `submit`, and `submit` itself, in one atomic set.
pub(crate) fn install_async_raft_proposer(
    shared: &SharedState,
    submit: Arc<AsyncRaftSubmit>,
) -> crate::Result<()> {
    let sequenced = wrap_async_raft_proposer(
        Arc::clone(&shared.vshard_admission_sequencer),
        Arc::clone(&submit),
    );
    let raw = raw_async_raft_proposer(Arc::clone(&submit));
    let expected_raw = Arc::clone(&raw);
    shared.install_async_raft_proposer_pair(sequenced, raw, submit)?;
    let installed_raw = shared.raw_async_raft_proposer()?;
    if !Arc::ptr_eq(installed_raw, &expected_raw) {
        return Err(crate::Error::Internal {
            detail: "async raft raw proposer identity changed during installation".into(),
        });
    }
    Ok(())
}

/// A submit whose proposal is applied before it returns: `proposer` answers
/// only at apply, as a test double does. The whole call is the propose phase.
#[cfg(test)]
pub(crate) fn applying_submit(proposer: Arc<AsyncRaftProposer>) -> Arc<AsyncRaftSubmit> {
    Arc::new(move |vshard_id, idempotency_key, data, deadline| {
        let proposer = Arc::clone(&proposer);
        Box::pin(async move {
            let applied = proposer(vshard_id, idempotency_key, data, deadline).await;
            Ok(ProposedWrite {
                at: None,
                applied: Box::pin(async move { applied }),
            })
        })
    })
}

/// The proposer a CRDT admission uses while it holds the vShard's slot:
/// propose, then wait for the apply, with no slot of its own.
fn raw_async_raft_proposer(submit: Arc<AsyncRaftSubmit>) -> Arc<AsyncRaftProposer> {
    Arc::new(move |vshard_id, idempotency_key, data, deadline| {
        let submit = Arc::clone(&submit);
        Box::pin(async move {
            let proposed = submit(vshard_id, idempotency_key, data, deadline).await?;
            proposed.applied.await
        })
    })
}

fn wrap_async_raft_proposer(
    sequencer: Arc<VShardAdmissionSequencer>,
    submit: Arc<AsyncRaftSubmit>,
) -> Arc<AsyncRaftProposer> {
    Arc::new(move |vshard_id, idempotency_key, data, deadline| {
        let sequencer = Arc::clone(&sequencer);
        let submit = Arc::clone(&submit);
        Box::pin(async move {
            if vshard_id >= VShardId::COUNT {
                return Err(crate::Error::Internal {
                    detail: format!("async raft proposer received invalid vShard {vshard_id}"),
                });
            }
            let vshard_id = VShardId::new(vshard_id);
            // The queue wait ends at the caller's deadline. A proposal that
            // leaves the queue then never reaches `submit`.
            let (proposed, _queued) = sequencer
                .propose_until(vshard_id, deadline, move || {
                    submit(vshard_id.as_u32(), idempotency_key, data, deadline)
                })
                .await?;
            // The slot is free again: the next write of the vShard proposes
            // while this one waits for its apply.
            proposed.applied.await
        })
    })
}

/// Wait until this node applied every write admitted to `vshard_id` before
/// the caller took its slot: through `last_proposed`, and through the commit
/// index this node holds for the vShard's group. A node with no routing
/// table runs no data group, and only `last_proposed` binds it.
pub(crate) async fn await_admitted_applies(
    state: &SharedState,
    vshard_id: VShardId,
    last_proposed: Option<ProposedAt>,
    deadline: std::time::Instant,
) -> crate::Result<()> {
    let group = if state.cluster_routing.is_some() {
        Some(
            crate::control::security::auth_fence::cluster::group_of_vshard(
                state,
                vshard_id.as_u32(),
            )?,
        )
    } else {
        None
    };
    let committed = group.and_then(|group_id| {
        state.raft_status_fn.get().and_then(|status| {
            status()
                .into_iter()
                .find(|g| g.group_id == group_id)
                .map(|g| ProposedAt {
                    group_id,
                    log_index: g.commit_index,
                })
        })
    });
    // A group this node no longer hosts applies nothing here to wait for:
    // the admission's fenced apply refuses a preview that missed a write.
    let hosted = |at: &ProposedAt| {
        group.is_none()
            || crate::control::security::auth_fence::cluster::hosts_group(state, at.group_id)
    };
    for at in [last_proposed, committed]
        .into_iter()
        .flatten()
        .filter(hosted)
    {
        crate::control::cluster::linearizable_read::wait_applied_through(
            state,
            at.group_id,
            at.log_index,
            crate::control::cluster::linearizable_read::StatementDeadline::at(deadline),
        )
        .await?;
    }
    Ok(())
}

#[cfg(test)]
#[path = "vshard_admission_tests.rs"]
mod tests;
