// SPDX-License-Identifier: BUSL-1.1

//! The install fence: the state an install holds back while it installs.
//!
//! A task proceeds only when its footprint is disjoint from the fence keys
//! and from the footprint of every task already waiting:
//! - a waiting read or write holds every later task of its keys
//! - a waiting whole-database task holds every later task of that database
//! - a waiting write holds every later write of its event vShard
//! - a waiting core task holds every later task with a footprint
//! - a waiting ordered read holds every later internal task
//! - background core work waits and holds nothing
//! - a stream marker's install waits while any fence is armed, since one
//!   install parks at a time. While it waits it holds later tasks of its
//!   keys and later writes of its event vShard, as a waiting write does
//!
//! A client task also waits while an earlier task of its connection and
//! vShard waits, so each client stream keeps its FIFO order. A task with an
//! empty footprint always proceeds.

use std::collections::{BTreeSet, VecDeque};

use nodedb_types::{NodeDbError, QualifiedCollection};

use crate::bridge::envelope::{ClientStream, Request};
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, RequestId, TenantId, TxnId, VShardId};
use crate::wal::RedoSyncStream;

use super::footprint::Footprint;

/// One piece of state an install writes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub(in crate::data::executor) enum FenceKey {
    /// A collection of `db`. `name` is the stored name a plan carries.
    Collection { db: DatabaseId, name: String },
    /// The graph state of `tenant` in `db`: its CSR partition, its interned
    /// labels and its edge store.
    Graph { db: DatabaseId, tenant: TenantId },
    /// The sync high-water mark of one producer's stream. The stream id
    /// hashes the engine and the bare collection name, so the key spans
    /// databases.
    SyncStream { producer_id: u64, stream_id: u64 },
    /// The tenant-wide CRDT state of `tenant` in `db`: the constraint
    /// validator, its dead-letter queue, its deferred queue and the array
    /// surrogate registry.
    CrdtTenant { db: DatabaseId, tenant: TenantId },
    /// The staging overlays, savepoints and resolve cursor of one
    /// transaction on this core.
    TxnOverlay(TxnId),
    /// The event partition of a vShard. The install's held events carry
    /// it. A write whose events carry it advances the partition past them.
    VShard(VShardId),
}

impl FenceKey {
    /// The key of the collection stored as `stored`, in the database the
    /// name carries. A name that carries no valid database is an error.
    pub(in crate::data::executor) fn of_stored_collection(
        stored: &str,
    ) -> Result<Self, NodeDbError> {
        Ok(FenceKey::Collection {
            db: QualifiedCollection::database_of_stored(stored)?,
            name: stored.to_owned(),
        })
    }

    /// The keys of every collection in `stored`, such as the collections a
    /// committed redo writes.
    pub(in crate::data::executor) fn of_stored_collections(
        stored: &[String],
    ) -> Result<Vec<Self>, NodeDbError> {
        stored
            .iter()
            .map(|name| Self::of_stored_collection(name))
            .collect()
    }

    /// The key of the stream mark `provenance` advances. Producer zero
    /// takes no part in producer sequencing: its frame advances no mark,
    /// and it has no key.
    pub(in crate::data::executor) fn sync_stream(
        provenance: &nodedb_types::sync::wire::SyncProvenance,
    ) -> Option<Self> {
        RedoSyncStream::of(provenance).map(Self::of_sync_stream)
    }

    /// The key of the mark of `stream`, a sync stream a marker declares.
    pub(in crate::data::executor) fn of_sync_stream(stream: RedoSyncStream) -> Self {
        FenceKey::SyncStream {
            producer_id: stream.producer_id,
            stream_id: stream.stream_id,
        }
    }

    /// The key of the collection `name` a read of database `db` names. A
    /// read that names no collection reads its whole vShard, which the
    /// vShard key holds. A name that is no collection name of `db` names
    /// no collection any write stores to. Neither has a key.
    pub(in crate::data::executor) fn of_read(db: DatabaseId, name: &str) -> Option<Self> {
        if name.is_empty() {
            return None;
        }
        let qualified = QualifiedCollection::from_request(db, name).ok()?;
        Some(FenceKey::Collection {
            db,
            name: qualified.as_str().to_owned(),
        })
    }

    /// The database the key belongs to. A vShard, a sync stream and a
    /// transaction's overlay span databases.
    pub(in crate::data::executor) fn database(&self) -> Option<DatabaseId> {
        match self {
            FenceKey::Collection { db, .. }
            | FenceKey::Graph { db, .. }
            | FenceKey::CrdtTenant { db, .. } => Some(*db),
            FenceKey::SyncStream { .. } | FenceKey::TxnOverlay(_) | FenceKey::VShard(_) => None,
        }
    }
}

/// The ordered stream of one client task: its node-qualified connection and
/// its vShard.
pub(in crate::data::executor) type StreamKey = (ClientStream, VShardId);

/// The stream of `request`. `None` for internal work, which orders against
/// no client stream.
pub(in crate::data::executor) fn stream_of(request: &Request) -> Option<StreamKey> {
    request
        .stream
        .connection()
        .map(|connection| (connection, request.vshard_id))
}

/// The union of the footprints and streams of every waiting task.
#[derive(Debug, Default)]
pub(in crate::data::executor) struct Blocked {
    /// The keys of the waiting reads and writes.
    keys: BTreeSet<FenceKey>,
    /// The databases of the waiting whole-database tasks.
    databases: BTreeSet<DatabaseId>,
    /// The event vShards of the waiting writes and whole-database tasks.
    vshards: BTreeSet<VShardId>,
    /// The client streams of every waiting task.
    streams: BTreeSet<StreamKey>,
    core: bool,
    /// An ordered read waits. It holds every later internal task.
    ordered: bool,
}

impl Blocked {
    /// Note a waiter of `footprint` on `stream`.
    fn add_waiter(&mut self, footprint: &Footprint, stream: Option<StreamKey>) {
        if let Some(stream) = stream {
            self.streams.insert(stream);
        }
        self.add(footprint);
    }

    fn add(&mut self, footprint: &Footprint) {
        match footprint {
            Footprint::Keys(keys) => self.keys.extend(keys.iter().cloned()),
            // A waiting marker holds what it declares, not the core.
            Footprint::Write { keys, vshard } | Footprint::WriteAfterPark { keys, vshard } => {
                self.keys.extend(keys.iter().cloned());
                self.vshards.insert(*vshard);
            }
            Footprint::WholeDatabase { db, vshard } => {
                self.databases.insert(*db);
                self.vshards.insert(*vshard);
            }
            Footprint::Core => self.core = true,
            // Its own stream holds its connection's later tasks.
            Footprint::Ordered => self.ordered = true,
            // It orders against no later task.
            Footprint::Background => {}
        }
    }

    fn holds_database(&self, db: DatabaseId) -> bool {
        self.databases.contains(&db) || self.keys.iter().any(|key| key.database() == Some(db))
    }
}

/// A task held back, with the footprint it was held by.
pub(in crate::data::executor) struct Waiter {
    task: ExecutionTask,
    footprint: Footprint,
}

/// The keys an install holds and the tasks that wait for its release.
pub(in crate::data::executor) struct InstallFence {
    /// The state the install writes.
    pub(in crate::data::executor) keys: BTreeSet<FenceKey>,
    /// Tasks held back, in arrival order.
    pub(in crate::data::executor) waiting: VecDeque<Waiter>,
    /// The union of the waiting tasks' footprints.
    pub(in crate::data::executor) blocked: Blocked,
    /// Maintenance came due while the fence was armed and skipped. The
    /// release runs it before any waiter re-enters.
    pub(in crate::data::executor) maintenance_owed: bool,
    /// The lowest LSN of an install whose events are still held. A heartbeat
    /// publishes below it.
    pub(in crate::data::executor) event_floor: Option<u64>,
}

impl InstallFence {
    /// A fence over `keys` with no task waiting.
    pub(in crate::data::executor) fn new(keys: BTreeSet<FenceKey>) -> Self {
        Self {
            keys,
            waiting: VecDeque::new(),
            blocked: Blocked::default(),
            maintenance_owed: false,
            event_floor: None,
        }
    }

    /// Whether a task of `footprint` proceeds past the fence now.
    pub(in crate::data::executor) fn admits(&self, footprint: &Footprint) -> bool {
        match footprint {
            Footprint::Keys(keys) => {
                keys.is_empty()
                    || (!self.blocked.core && keys.iter().all(|key| self.admits_key(key)))
            }
            Footprint::Write { keys, vshard } => {
                !self.blocked.core
                    && keys.iter().all(|key| self.admits_key(key))
                    && self.admits_vshard(*vshard)
            }
            Footprint::WholeDatabase { db, vshard } => {
                self.admits_database(*db) && self.admits_vshard(*vshard)
            }
            // One install parks at a time: a marker's install waits for
            // the armed fence to release.
            Footprint::WriteAfterPark { .. }
            | Footprint::Core
            | Footprint::Ordered
            | Footprint::Background => false,
        }
    }

    /// Whether a task of `footprint` on `stream` proceeds now. It passes
    /// the footprint check, and no earlier task of its stream waits. An
    /// internal task waits while an ordered read waits. A task with an
    /// empty footprint touches no fenced state and always proceeds.
    pub(in crate::data::executor) fn admits_task(
        &self,
        footprint: &Footprint,
        stream: Option<StreamKey>,
    ) -> bool {
        if matches!(footprint, Footprint::Keys(keys) if keys.is_empty()) {
            return true;
        }
        let stream_free = match stream {
            Some(stream) => !self.blocked.streams.contains(&stream),
            None => !self.blocked.ordered,
        };
        stream_free && self.admits(footprint)
    }

    /// Whether a task of `key` proceeds now. Neither the fence nor a
    /// waiting task holds the key, and no waiting whole-database task holds
    /// its database.
    fn admits_key(&self, key: &FenceKey) -> bool {
        !self.keys.contains(key)
            && !self.blocked.keys.contains(key)
            && key
                .database()
                .is_none_or(|db| !self.blocked.databases.contains(&db))
    }

    /// Whether a write whose events carry `vshard` proceeds now.
    fn admits_vshard(&self, vshard: VShardId) -> bool {
        !self.keys.contains(&FenceKey::VShard(vshard)) && !self.blocked.vshards.contains(&vshard)
    }

    /// Whether a task of any state of `db` proceeds now.
    fn admits_database(&self, db: DatabaseId) -> bool {
        !self.blocked.core
            && !self.blocked.holds_database(db)
            && !self.keys.iter().any(|key| key.database() == Some(db))
    }

    /// Hold `task`, whose footprint is `footprint`, behind every task
    /// already waiting.
    pub(in crate::data::executor) fn hold(&mut self, task: ExecutionTask, footprint: Footprint) {
        self.blocked
            .add_waiter(&footprint, stream_of(&task.request));
        self.waiting.push_back(Waiter { task, footprint });
    }

    /// Rebuild `blocked` from the footprints and streams of the tasks still
    /// waiting.
    fn recompute_blocked(&mut self) {
        let mut blocked = Blocked::default();
        for waiter in &self.waiting {
            blocked.add_waiter(&waiter.footprint, stream_of(&waiter.task.request));
        }
        self.blocked = blocked;
    }

    /// Remove the waiting task of `request_id`. Returns whether one waited.
    pub(in crate::data::executor) fn remove_waiter(&mut self, request_id: RequestId) -> bool {
        let Some(pos) = self
            .waiting
            .iter()
            .position(|waiter| waiter.task.request_id() == request_id)
        else {
            return false;
        };
        self.waiting.remove(pos);
        self.recompute_blocked();
        true
    }

    /// Take every waiting task past its deadline, in arrival order. The
    /// rest keep waiting.
    pub(in crate::data::executor) fn take_expired(&mut self) -> Vec<ExecutionTask> {
        if !self.waiting.iter().any(|waiter| waiter.task.is_expired()) {
            return Vec::new();
        }
        let (expired, live): (VecDeque<Waiter>, VecDeque<Waiter>) =
            std::mem::take(&mut self.waiting)
                .into_iter()
                .partition(|waiter| waiter.task.is_expired());
        self.waiting = live;
        self.recompute_blocked();
        expired.into_iter().map(|waiter| waiter.task).collect()
    }

    /// Take every waiting task, in arrival order, and clear `blocked`.
    pub(in crate::data::executor) fn take_waiters(&mut self) -> VecDeque<ExecutionTask> {
        self.blocked = Blocked::default();
        std::mem::take(&mut self.waiting)
            .into_iter()
            .map(|waiter| waiter.task)
            .collect()
    }
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
