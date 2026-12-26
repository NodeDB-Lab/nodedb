// SPDX-License-Identifier: BUSL-1.1

//! One group's place in the apply pipeline: the entries not yet started, in
//! log order, and the started entries not yet settled, in log order.
//!
//! Entries start in log order, and a write's enqueue returns before the next
//! entry of its group starts, so every core receives a group's writes in the
//! order the log fixed. They finish in any order. They settle in log
//! order: the group's applied index is the highest index with every earlier
//! entry finished, and its durable floor is the highest index with every
//! earlier entry durable.
//!
//! An entry this replica cannot apply as its peers do holds the lane. It
//! never settles, the applied index stays below it, and no later entry
//! starts. Only a snapshot install that covers it releases it.

use std::collections::VecDeque;

use nodedb_raft::message::LogEntry;

use crate::control::distributed_applier::applied_index::AppliedPrefix;
use crate::control::distributed_applier::propose_tracker::{ApplyingEntry, ProposeTracker};
use crate::control::server::shared::write_admission::plan_writes_user_data;
use crate::control::state::tenant_marks::{MarkSite, TenantMarks};
use crate::control::wal_replication::types::CalvinRedoMeta;
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite, decode_replicated_entry};

use super::proposal_gate::{PrefixStep, Settlement};

/// A committed entry handed to the loop and not yet started.
pub(super) struct QueuedEntry {
    pub entry: LogEntry,
    /// The entry decoded once on arrival. `None` for a leader-change no-op or
    /// bytes that do not decode as a replicated entry.
    pub decoded: Option<ReplicatedEntry>,
}

impl QueuedEntry {
    pub fn new(entry: LogEntry) -> Self {
        let decoded = if entry.data.is_empty() {
            None
        } else {
            ReplicatedEntry::from_bytes(&entry.data)
        };
        Self { entry, decoded }
    }

    /// The proposal's idempotency key, `0` when the entry carries none.
    pub fn proposal_key(&self) -> u64 {
        self.decoded.as_ref().map_or(0, |e| e.idempotency_key)
    }

    /// The metadata index the entry's proposer had applied, `0` when the
    /// entry carries none.
    pub fn metadata_floor(&self) -> u64 {
        self.decoded.as_ref().map_or(0, |e| e.metadata_floor)
    }

    /// `(tenant_id, write_hlc, restore_id)` of an entry that writes a
    /// tenant's data. A cut barrier, a Calvin read result or read timeout
    /// and a surrogate bind write no data, a Calvin slice that raises no write mark writes
    /// only derived rows or schema, and an entry with no proposer stamp has
    /// no commit HLC to record.
    pub fn write_stamp(&self) -> Option<(u64, u64, u64)> {
        let decoded = self.decoded.as_ref()?;
        if decoded.write_hlc == 0
            || matches!(
                decoded.write,
                ReplicatedWrite::CutBarrier { .. }
                    | ReplicatedWrite::MirrorSeal { .. }
                    | ReplicatedWrite::CalvinReadResult { .. }
                    | ReplicatedWrite::CalvinReadTimeout { .. }
                    | ReplicatedWrite::CalvinFrozenReply { .. }
                    | ReplicatedWrite::CalvinSequenceEffects { .. }
                    | ReplicatedWrite::SurrogateBind { .. }
                    | ReplicatedWrite::RedoChunk { .. }
                    | ReplicatedWrite::RedoAbandon { .. }
                    | ReplicatedWrite::TransactionRedo {
                        calvin: Some(CalvinRedoMeta {
                            user_write: false,
                            ..
                        }),
                        ..
                    }
            )
        {
            return None;
        }
        Some((decoded.tenant_id, decoded.write_hlc, decoded.restore_id))
    }

    /// Whether the entry's plan writes user data, as the write funnel decides
    /// for the writes it records. Decoded here only for an entry that never
    /// reaches the funnel: a second copy of an applied proposal.
    pub fn plan_writes_user_data(&self) -> bool {
        let Some(decoded) = self.decoded.as_ref() else {
            return false;
        };
        match &decoded.write {
            ReplicatedWrite::TransactionRedo { calvin, .. } => {
                calvin.as_ref().is_none_or(|meta| meta.user_write)
            }
            ReplicatedWrite::ArrayOp { .. }
            | ReplicatedWrite::ArrayCellPut { .. }
            | ReplicatedWrite::ArrayCellDelete { .. } => true,
            ReplicatedWrite::ArraySchema { .. }
            | ReplicatedWrite::CutBarrier { .. }
            | ReplicatedWrite::MirrorSeal { .. }
            | ReplicatedWrite::CalvinReadResult { .. }
            | ReplicatedWrite::CalvinReadTimeout { .. }
            | ReplicatedWrite::CalvinFrozenReply { .. }
            | ReplicatedWrite::CalvinSequenceEffects { .. }
            | ReplicatedWrite::SurrogateBind { .. }
            | ReplicatedWrite::RedoChunk { .. }
            | ReplicatedWrite::RedoAbandon { .. } => false,
            ReplicatedWrite::TenantPurge { .. }
            | ReplicatedWrite::CollectionConvert { .. }
            | ReplicatedWrite::RetentionDrop { .. } => true,
            _ => matches!(
                decode_replicated_entry(&self.entry.data),
                Ok(Some((_, _, plan, _))) if plan_writes_user_data(&plan)
            ),
        }
    }

    /// Whether the entry must apply with nothing else of its group in
    /// flight. The array paths await their own write inside the apply, so
    /// the loop cannot fix their arrival order at the core any other way,
    /// and a schema import must follow every earlier entry's apply. A topic
    /// publication awaits its proposal marker's fsync. A cut barrier
    /// persists its floor, and a capturing one snapshots its tenants, after
    /// every earlier entry and before every later one. A redo chunk or
    /// abandon changes the stream a later entry of its group reads. A mirror
    /// seal records that every earlier entry of the group concluded. A tenant
    /// purge and a conversion act on every earlier entry's rows, and no later
    /// entry reaches a core before their WAL barrier is durable. A retention
    /// drop flushes and removes every earlier entry's expired rows. A
    /// timeseries aggregate image installs over every earlier entry's rows.
    pub fn is_exclusive(&self) -> bool {
        self.decoded.as_ref().is_some_and(|e| {
            matches!(
                e.write,
                ReplicatedWrite::ArrayOp { .. }
                    | ReplicatedWrite::ArraySchema { .. }
                    | ReplicatedWrite::ArrayCellPut { .. }
                    | ReplicatedWrite::ArrayCellDelete { .. }
                    | ReplicatedWrite::TopicPublish { .. }
                    | ReplicatedWrite::CutBarrier { .. }
                    | ReplicatedWrite::MirrorSeal { .. }
                    | ReplicatedWrite::RedoChunk { .. }
                    | ReplicatedWrite::RedoAbandon { .. }
                    | ReplicatedWrite::TenantPurge { .. }
                    | ReplicatedWrite::CollectionConvert { .. }
                    | ReplicatedWrite::RetentionDrop { .. }
                    | ReplicatedWrite::TimeseriesAggregateImage { .. }
            )
        })
    }
}

/// Where a started entry stands.
pub(super) enum SlotState {
    /// The write's enqueue runs.
    Starting,
    /// The apply runs; its outcome arrives as a finished apply.
    Running,
    /// A backup's cut barrier. It completes once every earlier entry of its
    /// group settled.
    Barrier,
    /// The entry concluded.
    Concluded(PrefixStep),
    /// The entry holds the lane until a snapshot install covers it. Its
    /// reason is reported when the hold starts.
    Held,
}

impl From<Settlement> for SlotState {
    fn from(settlement: Settlement) -> Self {
        match settlement {
            Settlement::Settles(step) => Self::Concluded(step),
            Settlement::Holds(_) => Self::Held,
        }
    }
}

/// A started entry not yet settled.
pub(super) struct Slot {
    pub log_index: u64,
    pub proposal_key: u64,
    /// The collection the entry writes, when its apply named one.
    pub collection: Option<String>,
    /// `(tenant_id, commit_hlc, restore_id)` the entry records on its
    /// tenant's mark in this group once it settles, when it carries a
    /// proposer stamp. A non-zero `restore_id` raises the restore mark.
    pub write_mark: Option<(u64, u64, u64)>,
    /// Whether the entry's plan writes user data. Only such an entry raises
    /// its tenant's mark.
    pub user_write: bool,
    pub state: SlotState,
}

/// One group's apply pipeline.
pub(super) struct Lane {
    group_id: u64,
    pub backlog: VecDeque<QueuedEntry>,
    slots: VecDeque<Slot>,
    /// The entry the group's next start waits on: a write whose enqueue
    /// runs, or an exclusive entry that runs.
    pub blocking: Option<u64>,
    /// The durable prefix over every entry this process settled for the
    /// group. A break holds until a snapshot install covers it: an index
    /// saved past a non-durable entry lets the next boot skip it.
    prefix: AppliedPrefix,
    /// The floor last saved for the group.
    saved_floor: Option<u64>,
    /// The entry the last settle ended at.
    last_settled: Option<u64>,
    /// The highest backlog index whose barrier event folded ahead of its
    /// turn (see `barrier_prefold`).
    pub prefolded_through: u64,
}

impl Lane {
    pub fn new(group_id: u64) -> Self {
        Self {
            group_id,
            backlog: VecDeque::new(),
            slots: VecDeque::new(),
            blocking: None,
            prefix: AppliedPrefix::new(),
            saved_floor: None,
            last_settled: None,
            prefolded_through: 0,
        }
    }

    /// The group this lane applies.
    pub fn group_id(&self) -> u64 {
        self.group_id
    }

    /// The first started entry not yet settled.
    pub fn front_index(&self) -> Option<u64> {
        self.slots.front().map(|slot| slot.log_index)
    }

    /// The entry the last settle ended at.
    pub fn last_settled(&self) -> Option<u64> {
        self.last_settled
    }

    /// The first entry that holds the lane, if any. No entry starts after a
    /// hold, but one that already ran beside it can hold too.
    pub fn held_index(&self) -> Option<u64> {
        self.slots.iter().find_map(|slot| match slot.state {
            SlotState::Held => Some(slot.log_index),
            SlotState::Starting
            | SlotState::Running
            | SlotState::Barrier
            | SlotState::Concluded(_) => None,
        })
    }

    /// Whether an entry holds the lane.
    pub fn is_held(&self) -> bool {
        self.held_index().is_some()
    }

    /// Take the next entry when it can start now. `in_flight` says whether a
    /// copy of a proposal runs.
    pub fn next_startable(&mut self, in_flight: impl Fn(u64) -> bool) -> Option<QueuedEntry> {
        if self.blocking.is_some() || self.is_held() {
            return None;
        }
        let front = self.backlog.front()?;
        if front.is_exclusive() && self.has_running() {
            return None;
        }
        if in_flight(front.proposal_key()) {
            return None;
        }
        self.backlog.pop_front()
    }

    /// The proposal key of the entry at `log_index` while it starts or runs.
    pub fn running_key(&self, log_index: u64) -> Option<u64> {
        self.slots.iter().find_map(|slot| {
            let running = matches!(slot.state, SlotState::Starting | SlotState::Running);
            (slot.log_index == log_index && running).then_some(slot.proposal_key)
        })
    }

    /// Whether any started entry of the group has not concluded.
    pub fn has_running(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| matches!(slot.state, SlotState::Starting | SlotState::Running))
    }

    /// Record that the enqueue of the entry at `log_index` returned: its
    /// state is `state` now, its apply named `collection`, and `user_write`
    /// says whether its plan writes user data. Returns `false` when no entry
    /// at that index is starting.
    pub fn enqueued(
        &mut self,
        log_index: u64,
        state: SlotState,
        collection: Option<String>,
        user_write: bool,
    ) -> bool {
        let Some(slot) = self.slot_mut(log_index) else {
            return false;
        };
        if !matches!(slot.state, SlotState::Starting) {
            return false;
        }
        slot.state = state;
        slot.user_write = user_write;
        if collection.is_some() {
            slot.collection = collection;
        }
        if self.blocking == Some(log_index) {
            self.blocking = None;
        }
        true
    }

    fn slot_mut(&mut self, log_index: u64) -> Option<&mut Slot> {
        let position = self
            .slots
            .binary_search_by_key(&log_index, |slot| slot.log_index)
            .ok()?;
        self.slots.get_mut(position)
    }

    pub fn push(&mut self, slot: Slot) {
        self.slots.push_back(slot);
    }

    /// Conclude the running entry at `log_index`: `conclude` receives its
    /// proposal key and returns how it stands in the lane. `wrote_rows` says
    /// whether the apply wrote the entry's rows; an entry that wrote none
    /// raises no tenant write mark. Returns `false` when no running entry
    /// has that index.
    pub fn conclude(
        &mut self,
        log_index: u64,
        wrote_rows: bool,
        conclude: impl FnOnce(u64) -> Settlement,
    ) -> bool {
        let Some(slot) = self.slot_mut(log_index) else {
            return false;
        };
        if !matches!(slot.state, SlotState::Running) {
            return false;
        }
        slot.user_write &= wrote_rows;
        slot.state = SlotState::from(conclude(slot.proposal_key));
        if self.blocking == Some(log_index) {
            self.blocking = None;
        }
        true
    }

    /// Settle every concluded entry at the front, in log order: complete a
    /// barrier's waiter, raise the tenant's write mark in this group, extend
    /// or break the durable prefix, and advance the applied watermark. The
    /// mark rises first, so a reader that waited for the applied index sees
    /// it. A held entry stops the pass: the applied index stays below it.
    /// Returns how many entries settled.
    pub fn settle(&mut self, tracker: &ProposeTracker, marks: &TenantMarks) -> usize {
        let mut settled = 0;
        while let Some(front) = self.slots.front() {
            let step = match front.state {
                SlotState::Starting | SlotState::Running | SlotState::Held => break,
                SlotState::Barrier => {
                    // Every entry before the barrier finished; a waiting
                    // backup can snapshot this group now.
                    tracker.complete(
                        self.group_id,
                        front.log_index,
                        front.proposal_key,
                        Ok(crate::control::distributed_applier::AppliedWrite::new(
                            Vec::new(),
                        )),
                    );
                    PrefixStep::Neutral
                }
                SlotState::Concluded(step) => step,
            };
            let log_index = front.log_index;
            if front.user_write
                && let Some((tenant_id, commit_hlc, restore_id)) = front.write_mark
            {
                if restore_id == 0 {
                    marks.raise(
                        self.group_id,
                        tenant_id,
                        commit_hlc,
                        MarkSite::ReplicatedApply,
                        front.collection.as_deref(),
                    );
                } else {
                    marks.raise_restore(
                        self.group_id,
                        tenant_id,
                        commit_hlc,
                        front.collection.as_deref(),
                        restore_id,
                    );
                }
            }
            self.slots.pop_front();
            match step {
                PrefixStep::Neutral => self.prefix.skip(),
                PrefixStep::Record(durable) => self.prefix.record(log_index, durable),
            }
            tracker.note_applied(self.group_id, log_index);
            self.last_settled = Some(log_index);
            settled += 1;
        }
        tracker.note_applying(
            self.group_id,
            self.slots.front().map(|slot| ApplyingEntry {
                group_id: self.group_id,
                log_index: slot.log_index,
                collection: slot.collection.clone(),
            }),
        );
        settled
    }

    /// Count every entry of the group through `installed_through` durable.
    /// An installed snapshot holds their state, so a break at or below it
    /// heals, and every held entry at or below it concludes. Returns their
    /// proposal keys.
    ///
    /// The caller passes the index it read under the group's apply gate,
    /// before it admits an entry. Every entry above the index reaches the
    /// lane after the install, so none settles before this call.
    pub fn cover_through(&mut self, installed_through: u64) -> Vec<u64> {
        self.prefix.cover_through(installed_through);
        self.slots
            .iter_mut()
            .filter(|slot| {
                slot.log_index <= installed_through && matches!(slot.state, SlotState::Held)
            })
            .map(|slot| {
                slot.state = SlotState::Concluded(PrefixStep::Record(true));
                slot.proposal_key
            })
            .collect()
    }

    /// The durable floor to save, when it moved past the floor last saved,
    /// without taking it.
    pub fn floor_to_save(&self) -> Option<u64> {
        let floor = self.prefix.floor()?;
        self.saved_floor
            .is_none_or(|saved| saved < floor)
            .then_some(floor)
    }

    /// The durable floor to save, when it moved past the floor last saved.
    pub fn take_floor_to_save(&mut self) -> Option<u64> {
        let floor = self.prefix.floor()?;
        if self.saved_floor.is_some_and(|saved| saved >= floor) {
            return None;
        }
        self.saved_floor = Some(floor);
        Some(floor)
    }
}

#[cfg(test)]
#[path = "lane_tests.rs"]
mod tests;
