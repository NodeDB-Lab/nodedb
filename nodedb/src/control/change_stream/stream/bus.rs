// SPDX-License-Identifier: BUSL-1.1

//! The Control-Plane change stream: a bounded replay ring over partitioned
//! feeds, and the live broadcast that follows it.
//!
//! In a cluster every replica of a data group publishes the group's writes
//! as the apply loop settles them, in log order, at their log positions.
//! The group leader forwards the feed's new events to the nodes that do not
//! replicate the group (see [`super::fanout`]). Every node therefore holds
//! the full feed at the same positions, and a cursor from any node resumes
//! on any other. Each feed is journaled durably (see [`super::journaling`]),
//! so a cursor inside retention also resumes after a restart.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};

use tracing::debug;

use crate::control::change_stream::journal::ChangeJournal;
use crate::control::change_stream::unjournaled::UnjournaledEntries;
use crate::event::cdc::CdcOffset;
use crate::types::{DatabaseId, TenantId};

use super::fanout::ChangeFanout;
use super::journal_debt::JournalDebt;
use super::ring::{AppendedRun, ChangeRun, ReplayError, ReplayRing, ReplaySnapshot, ReplayStart};
use super::staged::{HeldGauge, StagedEntry};
use super::{ChangeEvent, ChangePartition, SequencedChangeEvent, Subscription};

pub(super) struct BusState {
    pub(super) ring: ReplayRing,
    /// `(group, log index)` to the entry's staged changes. Bounded by the
    /// apply pipeline's window: every staged entry settles.
    pub(super) staged: BTreeMap<(u64, u64), StagedEntry>,
    /// Per data group, settled events above the group's saved applied
    /// floor that the journal lacks, which it takes when the floor rises
    /// past them. A spilled page is in the journal already and never here.
    pub(super) group_pending: BTreeMap<u64, Vec<SequencedChangeEvent>>,
    /// The events `staged` and `group_pending` hold in memory.
    pub(super) held: HeldGauge,
    /// The groups whose settled events the journal refused.
    pub(super) debt: JournalDebt,
}

/// Control-plane change notification bus.
pub struct ChangeStream {
    sender: tokio::sync::broadcast::Sender<SequencedChangeEvent>,
    legacy_sender: tokio::sync::broadcast::Sender<ChangeEvent>,
    next_sub_id: AtomicU64,
    active_subscriptions: Arc<AtomicU64>,
    events_published: AtomicU64,
    last_lsn: AtomicU64,
    state: std::sync::Mutex<BusState>,
    pub(super) fanout: ChangeFanout,
    /// The durable journal every feed is written to, once attached.
    pub(super) journal: OnceLock<Arc<ChangeJournal>>,
    /// The applied entries whose events the journal does not hold yet.
    unjournaled: UnjournaledEntries,
    capacity: usize,
}

impl ChangeStream {
    pub fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let (sender, _) = tokio::sync::broadcast::channel(capacity);
        let (legacy_sender, _) = tokio::sync::broadcast::channel(capacity);
        Self {
            sender,
            legacy_sender,
            next_sub_id: AtomicU64::new(1),
            active_subscriptions: Arc::new(AtomicU64::new(0)),
            events_published: AtomicU64::new(0),
            last_lsn: AtomicU64::new(0),
            state: std::sync::Mutex::new(BusState {
                ring: ReplayRing::new(capacity),
                staged: BTreeMap::new(),
                group_pending: BTreeMap::new(),
                held: HeldGauge::default(),
                debt: JournalDebt::default(),
            }),
            fanout: ChangeFanout::default(),
            journal: OnceLock::new(),
            unjournaled: UnjournaledEntries::new(),
            capacity,
        }
    }

    /// The applied data-group entries whose change events the journal does
    /// not hold yet, which a restart stages again.
    pub fn unjournaled(&self) -> &UnjournaledEntries {
        &self.unjournaled
    }

    /// Events the replay ring holds.
    pub fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn lock(&self) -> std::sync::MutexGuard<'_, BusState> {
        self.state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub fn subscribe(
        &self,
        collection_filter: Option<String>,
        tenant_filter: Option<TenantId>,
    ) -> Subscription {
        self.subscribe_scoped(collection_filter, tenant_filter, Some(DatabaseId::DEFAULT))
    }

    pub fn subscribe_in_database(
        &self,
        collection_filter: Option<String>,
        tenant_filter: Option<TenantId>,
        database_id: DatabaseId,
    ) -> Subscription {
        self.subscribe_scoped(collection_filter, tenant_filter, Some(database_id))
    }

    /// The receivers and the start cursor are taken under the ring lock, so
    /// the subscription receives exactly the events past its start cursor.
    fn subscribe_scoped(
        &self,
        collection_filter: Option<String>,
        tenant_filter: Option<TenantId>,
        database_filter: Option<DatabaseId>,
    ) -> Subscription {
        let id = self.next_sub_id.fetch_add(1, Ordering::Relaxed);
        self.active_subscriptions.fetch_add(1, Ordering::Relaxed);
        debug!(
            id,
            ?collection_filter,
            ?tenant_filter,
            ?database_filter,
            "change stream: new subscription"
        );
        let state = self.lock();
        Subscription {
            id,
            receiver: self.legacy_sender.subscribe(),
            collection_filter,
            tenant_filter,
            field_filter: Vec::new(),
            sequenced_receiver: self.sender.subscribe(),
            database_filter,
            active_counter: Arc::clone(&self.active_subscriptions),
            start: state.ring.head(),
        }
    }

    /// Record that a snapshot install covered `group_id`'s entries through
    /// `last_included_index`. This node never applies them, so it holds none
    /// of their events. A cursor below the install expires at once. Staged
    /// changes of a covered entry never settle, so they are dropped.
    pub(crate) fn install_group_floor(&self, group_id: u64, last_included_index: u64) {
        let mut guard = self.lock();
        let state = &mut *guard;
        let held = &mut state.held;
        state.staged.retain(|&(group, index), entry| {
            let kept = group != group_id || index > last_included_index;
            if !kept {
                held.sub(entry.held.len());
            }
            kept
        });
        state.ring.raise_floor(
            ChangePartition(group_id),
            CdcOffset::whole_index(last_included_index),
        );
    }

    pub(super) fn append_locked(&self, state: &mut BusState, run: ChangeRun) -> AppendedRun {
        let appended = state.ring.append(run);
        for event in &appended.events {
            self.last_lsn
                .fetch_max(event.lsn.as_u64(), Ordering::Relaxed);
            let _ = self.sender.send(event.clone());
            // The raw compatibility channel represents only the legacy
            // default database. It carries no database identity and must not
            // disclose non-default database events to legacy consumers.
            if event.database_id() == DatabaseId::DEFAULT {
                let _ = self.legacy_sender.send(event.event().clone());
            }
            self.events_published.fetch_add(1, Ordering::Relaxed);
        }
        appended
    }

    /// Wake the feed of `partition`'s new events to the nodes that do not
    /// replicate it, when this node leads it.
    pub(crate) fn forward(
        &self,
        shared: &Arc<crate::control::state::SharedState>,
        partition: ChangePartition,
    ) {
        if self.fanout.wake(shared, partition, false) {
            self.fanout.ensure_heartbeat(shared);
        }
    }

    /// Wake the feed of every partition this node leads, with the feed
    /// position advanced past a stretch with no event too.
    pub(crate) fn heartbeat(&self, shared: &Arc<crate::control::state::SharedState>) {
        for partition in self.partitions() {
            self.fanout.wake(shared, partition, true);
        }
    }

    /// Every partition this node saw.
    pub(crate) fn partitions(&self) -> Vec<ChangePartition> {
        self.lock().ring.partitions()
    }

    pub fn subscriber_count(&self) -> u64 {
        self.active_subscriptions.load(Ordering::Relaxed)
    }

    pub fn events_published(&self) -> u64 {
        self.events_published.load(Ordering::Relaxed)
    }

    /// Maximum observed WAL LSN; this is observability only, never replay state.
    pub fn last_lsn(&self) -> u64 {
        self.last_lsn.load(Ordering::Relaxed)
    }

    pub fn query_changes(
        &self,
        tenant_id: TenantId,
        collection: Option<&str>,
        start: ReplayStart,
        limit: usize,
    ) -> Result<ReplaySnapshot, ReplayError> {
        self.query_changes_in_database(tenant_id, DatabaseId::DEFAULT, collection, start, limit)
    }

    pub fn query_changes_in_database(
        &self,
        tenant_id: TenantId,
        database_id: DatabaseId,
        collection: Option<&str>,
        start: ReplayStart,
        limit: usize,
    ) -> Result<ReplaySnapshot, ReplayError> {
        self.replay(
            super::ring::ReplayScope {
                tenant_id,
                database_id,
                collection,
            },
            &start,
            limit,
        )
    }

    /// No-op: `Subscription::drop` decrements the active subscriber count.
    pub fn unsubscribe(&self) {}

    /// Publish `events` as the data-group entry `(group_id, log_index)`,
    /// the way a replica's apply stages the entry's changes and its apply
    /// loop settles it.
    #[cfg(test)]
    pub(crate) fn settle_entry(
        &self,
        group_id: u64,
        log_index: u64,
        database_id: DatabaseId,
        events: Vec<ChangeEvent>,
    ) {
        self.stage(group_id, log_index, database_id, events);
        self.settle_group(group_id, log_index, log_index);
    }
}

#[cfg(test)]
#[path = "bus_tests.rs"]
mod tests;
