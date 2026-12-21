// SPDX-License-Identifier: BUSL-1.1

//! In-flight query holds per descriptor, so a lease this node loses can end
//! the queries still running under it.
//!
//! A query registers here when its [`super::QueryLeaseScope`] is built and
//! deregisters when the scope drops. Two events revoke holds:
//!
//! - A `DescriptorLeaseRelease` for this node applies here. Other nodes then
//!   treat the lease as gone and a DDL drain can pass.
//! - This node self-fences: it has lost metadata-leader contact long enough
//!   that other nodes can release its leases.
//!
//! A revoked query ends with [`Error::RetryableSchemaChanged`], so the client
//! retries it against the current descriptor version.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use nodedb_cluster::DescriptorId;
use tokio::sync::watch;

use crate::control::state::SharedState;
use crate::error::Error;

/// Cap on query holds tracked at once on one node. An untracked hold
/// cannot be revoked, so admission past the cap fails with a retryable error.
const MAX_TRACKED_LEASE_HOLDS: usize = 65_536;

/// The revocation signal of one query's lease scope.
#[derive(Debug)]
pub struct LeaseRevocation {
    /// `Some(detail)` once revoked. Set once, never cleared.
    state: watch::Sender<Option<String>>,
}

impl LeaseRevocation {
    fn new() -> Self {
        let (state, _) = watch::channel(None);
        Self { state }
    }

    /// Mark the scope revoked because this node lost its lease on `descriptor`.
    /// A second revocation keeps the first reason.
    pub fn revoke(&self, descriptor: &DescriptorId) {
        self.state.send_if_modified(|state| {
            if state.is_some() {
                return false;
            }
            *state = Some(format!(
                "{descriptor:?} (this node lost its descriptor lease while the statement ran)"
            ));
            true
        });
    }

    /// The retryable error for a revoked scope, or `None` while it is live.
    pub fn revoked_error(&self) -> Option<Error> {
        self.state
            .borrow()
            .clone()
            .map(|descriptor| Error::RetryableSchemaChanged { descriptor })
    }

    /// Resolve with the retryable error once the scope is revoked.
    pub async fn revoked(&self) -> Error {
        let mut rx = self.state.subscribe();
        loop {
            if let Some(descriptor) = rx.borrow_and_update().clone() {
                return Error::RetryableSchemaChanged { descriptor };
            }
            if rx.changed().await.is_err() {
                // The sender lives as long as `self`, so this never resolves.
                std::future::pending::<()>().await;
            }
        }
    }
}

#[derive(Debug, Default)]
struct HoldersInner {
    next_key: u64,
    total: usize,
    by_descriptor: HashMap<DescriptorId, HashMap<u64, Arc<LeaseRevocation>>>,
    /// The exact `(descriptor, version)` holds of each ticket with an owner,
    /// by owner, then by ticket key.
    by_owner: HashMap<u64, HashMap<u64, Vec<(DescriptorId, u64)>>>,
}

/// Every in-flight query hold on this node, keyed by descriptor.
#[derive(Debug, Default)]
pub struct LeaseHolders {
    inner: Mutex<HoldersInner>,
}

/// One registered query hold. Pass it back to [`LeaseHolders::deregister`].
#[derive(Debug)]
pub struct HolderTicket {
    key: u64,
    descriptors: Vec<DescriptorId>,
    owner: Option<u64>,
    revocation: Arc<LeaseRevocation>,
}

impl HolderTicket {
    pub fn revocation(&self) -> &Arc<LeaseRevocation> {
        &self.revocation
    }
}

impl LeaseHolders {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register one query holding the exact `(descriptor, version)` pairs in
    /// `holds`. `owner` is the connection the query runs on, `None` outside
    /// a connection (see `session::hold_owner`). Fails with a retryable
    /// error when the node already tracks [`MAX_TRACKED_LEASE_HOLDS`] holds.
    pub fn register(
        &self,
        holds: &[(DescriptorId, u64)],
        owner: Option<u64>,
    ) -> Result<HolderTicket, Error> {
        let mut seen = std::collections::HashSet::with_capacity(holds.len());
        let descriptors: Vec<DescriptorId> = holds
            .iter()
            .filter(|(id, _)| seen.insert(id))
            .map(|(id, _)| id.clone())
            .collect();
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        if inner.total.saturating_add(descriptors.len()) > MAX_TRACKED_LEASE_HOLDS {
            return Err(Error::RetryableSchemaChanged {
                descriptor: format!(
                    "{descriptors:?} (descriptor lease holder table full at \
                     {MAX_TRACKED_LEASE_HOLDS} holds; retry once statements finish)"
                ),
            });
        }
        let key = inner.next_key;
        inner.next_key = inner.next_key.wrapping_add(1);
        let revocation = Arc::new(LeaseRevocation::new());
        for descriptor in &descriptors {
            inner
                .by_descriptor
                .entry(descriptor.clone())
                .or_default()
                .insert(key, Arc::clone(&revocation));
        }
        inner.total = inner.total.saturating_add(descriptors.len());
        if let Some(owner) = owner {
            inner
                .by_owner
                .entry(owner)
                .or_default()
                .insert(key, holds.to_vec());
        }
        Ok(HolderTicket {
            key,
            descriptors,
            owner,
            revocation,
        })
    }

    /// Remove a hold at query end.
    pub fn deregister(&self, ticket: &HolderTicket) {
        let mut inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut removed = 0usize;
        for descriptor in &ticket.descriptors {
            if let Some(holders) = inner.by_descriptor.get_mut(descriptor) {
                if holders.remove(&ticket.key).is_some() {
                    removed += 1;
                }
                if holders.is_empty() {
                    inner.by_descriptor.remove(descriptor);
                }
            }
        }
        inner.total = inner.total.saturating_sub(removed);
        if let Some(owner) = ticket.owner
            && let Some(tickets) = inner.by_owner.get_mut(&owner)
        {
            tickets.remove(&ticket.key);
            if tickets.is_empty() {
                inner.by_owner.remove(&owner);
            }
        }
    }

    /// Whether a hold that `owner` keeps is at a version an active drain in
    /// `drains` covers. Such a drain waits for that hold, so a statement on
    /// the same connection cannot wait for the drain to end.
    pub fn owner_blocks_drain(&self, owner: u64, drains: &super::DescriptorDrainTracker) -> bool {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        inner.by_owner.get(&owner).is_some_and(|tickets| {
            tickets
                .values()
                .flatten()
                .any(|(id, version)| drains.is_draining(id, *version))
        })
    }

    /// Revoke every hold on any of `descriptors`. Returns how many queries
    /// were revoked.
    pub fn revoke(&self, descriptors: &[DescriptorId]) -> usize {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut revoked = 0usize;
        for descriptor in descriptors {
            if let Some(holders) = inner.by_descriptor.get(descriptor) {
                for revocation in holders.values() {
                    revocation.revoke(descriptor);
                    revoked += 1;
                }
            }
        }
        revoked
    }

    /// Revoke every hold on this node. Returns how many holds were revoked.
    pub fn revoke_all(&self) -> usize {
        let inner = self.inner.lock().unwrap_or_else(|p| p.into_inner());
        let mut revoked = 0usize;
        for (descriptor, holders) in &inner.by_descriptor {
            for revocation in holders.values() {
                revocation.revoke(descriptor);
                revoked += 1;
            }
        }
        revoked
    }

    /// Number of tracked holds.
    pub fn tracked(&self) -> usize {
        self.inner.lock().unwrap_or_else(|p| p.into_inner()).total
    }
}

/// Revoke this node's queries on `descriptor_ids` when a committed
/// `DescriptorLeaseRelease` for `released_node` applies here.
pub fn revoke_on_release(
    shared: &SharedState,
    released_node: u64,
    descriptor_ids: &[DescriptorId],
) {
    if released_node != shared.node_id {
        return;
    }
    let revoked = shared.lease_runtime.holders.revoke(descriptor_ids);
    if revoked > 0 {
        tracing::info!(
            revoked,
            descriptors = descriptor_ids.len(),
            "descriptor lease released while in use; revoked in-flight statements"
        );
    }
}

/// Revoke every in-flight query on this node once it has gone
/// [`nodedb_cluster::LEASE_SELF_FENCE_WINDOW`] without metadata-leader
/// contact. Called periodically by the lease renewal loop.
///
/// Only lost contact counts here. A replica merely behind on apply refuses
/// its cached lease for new statements, but its running ones stay valid:
/// other nodes release a lease only after Raft silence, not apply lag. Before
/// `start_raft` installs the contact check, nothing is revoked.
pub fn revoke_if_fenced(shared: &SharedState) {
    let Some(in_contact) = shared.lease_runtime.metadata_contact.get() else {
        return;
    };
    if in_contact(nodedb_cluster::LEASE_SELF_FENCE_WINDOW) {
        return;
    }
    let revoked = shared.lease_runtime.holders.revoke_all();
    if revoked > 0 {
        tracing::warn!(
            revoked,
            "metadata-leader contact lost past the lease self-fence window; \
             revoked in-flight statements"
        );
    }
}

#[cfg(test)]
#[path = "holders_tests.rs"]
mod tests;
