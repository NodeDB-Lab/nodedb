// SPDX-License-Identifier: BUSL-1.1

//! Redb-backed retry queue and dead-letter queue for FCM push notifications.
//!
//! Both queues store [`PushQueueEntry`] records keyed by a monotonic `u64`
//! `entry_id`. Neither queue ever stores raw `fcm_token` values: on retry, the
//! worker re-fetches active tokens from `_push_devices`.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};

use redb::TableDefinition;
use tracing::warn;

use crate::event::redb_store::RedbStore;

/// redb table: monotonic `entry_id` -> MessagePack `PushQueueEntry`.
const PUSH_RETRY_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("push_retry");
const PUSH_RETRY_FILE: &str = "push_retry.redb";

/// redb table: monotonic `entry_id` -> MessagePack `PushQueueEntry`.
const PUSH_DLQ_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("push_dlq");
const PUSH_DLQ_FILE: &str = "push_dlq.redb";

/// Maximum DLQ entries per node (bounded to prevent unbounded disk growth).
pub const DEFAULT_MAX_ENTRIES: usize = 100_000;

/// Serialized push retry / DLQ record.
///
/// Intentionally carries NO raw `fcm_token` field. Retries resolve active
/// tokens from `_push_devices` using `user_id` or `target_key`.
#[derive(Debug, Clone, PartialEq, Eq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub struct PushQueueEntry {
    pub entry_id: u64,
    pub database_id: u64,
    pub tenant_id: u64,
    pub outbox_id: String,
    pub target_key: String,
    pub user_id: Option<String>,
    pub title: String,
    pub body: String,
    pub data: Vec<(String, String)>,
    pub image_url: Option<String>,
    pub click_action: Option<String>,
    pub ttl_secs: u32,
    pub priority: String,
    pub collapse_key: Option<String>,
    pub error_code: String,
    pub attempts: u32,
    pub next_attempt_at_ms: u64,
    pub created_at_ms: u64,
    pub resolved: bool,
}

/// Bundled retry queue and DLQ initialized by the Event Plane at startup.
pub struct PushQueues {
    pub retry_queue: Mutex<PushRetryQueue>,
    pub dlq: Mutex<PushDlq>,
    pub concurrency: Arc<super::worker::PushConcurrency>,
}

impl PushQueues {
    /// Open both `push_retry.redb` and `push_dlq.redb` under `{data_dir}/event_plane/`.
    pub fn open(data_dir: &Path) -> crate::Result<Self> {
        Ok(Self {
            retry_queue: Mutex::new(PushRetryQueue::open(data_dir)?),
            dlq: Mutex::new(PushDlq::open(data_dir)?),
            concurrency: Arc::new(super::worker::PushConcurrency::new()),
        })
    }

    /// Construct in-memory queues for unit tests.
    pub fn in_memory() -> Self {
        Self {
            retry_queue: Mutex::new(PushRetryQueue::in_memory()),
            dlq: Mutex::new(PushDlq::in_memory(DEFAULT_MAX_ENTRIES)),
            concurrency: Arc::new(super::worker::PushConcurrency::new()),
        }
    }
}

/// Durable retry queue ordered by `(next_attempt_at_ms, entry_id)`.
pub struct PushRetryQueue {
    store: Option<RedbStore<PushQueueEntry>>,
    entries: BTreeMap<u64, PushQueueEntry>,
    due_index: BTreeSet<(u64, u64)>,
    next_entry_id: u64,
}

impl PushRetryQueue {
    /// Open or create `{data_dir}/event_plane/push_retry.redb` and rebuild the
    /// `(next_attempt_at_ms, entry_id)` index from persisted records.
    pub fn open(data_dir: &Path) -> crate::Result<Self> {
        let store: RedbStore<PushQueueEntry> =
            RedbStore::open(data_dir, PUSH_RETRY_FILE, PUSH_RETRY_TABLE, "push_retry")?;
        let loaded = store.load()?;
        let mut entries = BTreeMap::new();
        let mut due_index = BTreeSet::new();
        for entry in loaded.records {
            due_index.insert((entry.next_attempt_at_ms, entry.entry_id));
            entries.insert(entry.entry_id, entry);
        }
        Ok(Self {
            store: Some(store),
            entries,
            due_index,
            next_entry_id: loaded.next_key,
        })
    }

    /// Create an in-memory retry queue for unit tests.
    pub fn in_memory() -> Self {
        Self {
            store: None,
            entries: BTreeMap::new(),
            due_index: BTreeSet::new(),
            next_entry_id: 1,
        }
    }

    /// Persist and index a retry entry, assigning its monotonic `entry_id`.
    pub fn enqueue(&mut self, mut entry: PushQueueEntry) -> crate::Result<u64> {
        let id = self.next_entry_id;
        entry.entry_id = id;
        if let Some(store) = &self.store {
            store.put(id, &entry)?;
        }
        self.next_entry_id = id.saturating_add(1);
        self.due_index.insert((entry.next_attempt_at_ms, id));
        self.entries.insert(id, entry);
        Ok(id)
    }

    /// Persist and index a batch of retry entries in a single redb write transaction.
    pub fn enqueue_batch(&mut self, entries: Vec<PushQueueEntry>) -> crate::Result<Vec<u64>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let mut assigned = Vec::with_capacity(entries.len());
        let mut next_id = self.next_entry_id;
        for mut entry in entries {
            entry.entry_id = next_id;
            assigned.push((next_id, entry));
            next_id = next_id.saturating_add(1);
        }
        if let Some(store) = &self.store {
            let batch: Vec<_> = assigned.iter().map(|(id, e)| (*id, e)).collect();
            store.put_batch(&batch)?;
        }
        let mut ids = Vec::with_capacity(assigned.len());
        self.next_entry_id = next_id;
        for (id, entry) in assigned {
            self.due_index.insert((entry.next_attempt_at_ms, id));
            self.entries.insert(id, entry);
            ids.push(id);
        }
        Ok(ids)
    }

    /// Update an existing retry entry in place (preserving its `entry_id`).
    pub fn update_attempt(&mut self, entry: PushQueueEntry) -> crate::Result<()> {
        let id = entry.entry_id;
        if let Some(store) = &self.store {
            store.put(id, &entry)?;
        }
        if let Some(old) = self.entries.get(&id) {
            self.due_index.remove(&(old.next_attempt_at_ms, id));
        }
        self.due_index.insert((entry.next_attempt_at_ms, id));
        self.entries.insert(id, entry);
        Ok(())
    }

    /// Remove and return up to `max_batch` entries with `next_attempt_at_ms <= now_ms`.
    pub fn take_due(
        &mut self,
        now_ms: u64,
        max_batch: usize,
    ) -> crate::Result<Vec<PushQueueEntry>> {
        if max_batch == 0 {
            return Ok(Vec::new());
        }
        let due_keys: Vec<(u64, u64)> = self
            .due_index
            .iter()
            .take_while(|(due_ms, _)| *due_ms <= now_ms)
            .take(max_batch)
            .copied()
            .collect();
        if due_keys.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(store) = &self.store {
            let ids: Vec<u64> = due_keys.iter().map(|&(_, id)| id).collect();
            store.remove_keys(&ids)?;
        }
        let mut out = Vec::with_capacity(due_keys.len());
        for key in due_keys {
            self.due_index.remove(&key);
            if let Some(entry) = self.entries.remove(&key.1) {
                out.push(entry);
            }
        }
        Ok(out)
    }

    /// Return up to `max_batch` due entries while extending their
    /// `next_attempt_at_ms` by `lease_ms` in redb without deleting them.
    ///
    /// If the process crashes before [`Self::ack_remove`] runs, the entries
    /// become due again once the lease expires.
    pub fn peek_due_and_lease(
        &mut self,
        now_ms: u64,
        lease_ms: u64,
        max_batch: usize,
    ) -> crate::Result<Vec<PushQueueEntry>> {
        self.peek_due_and_lease_filtered(now_ms, lease_ms, max_batch, |_| true)
    }
    /// Like [`Self::peek_due_and_lease`], leasing only entries whose `database_id` passes `allow_db`.
    pub fn peek_due_and_lease_filtered(
        &mut self,
        now_ms: u64,
        lease_ms: u64,
        max_batch: usize,
        allow_db: impl Fn(u64) -> bool,
    ) -> crate::Result<Vec<PushQueueEntry>> {
        if max_batch == 0 {
            return Ok(Vec::new());
        }
        let due_keys: Vec<(u64, u64)> = self
            .due_index
            .iter()
            .take_while(|(due_ms, _)| *due_ms <= now_ms)
            .filter(|(_, id)| {
                self.entries
                    .get(id)
                    .is_some_and(|e| allow_db(e.database_id))
            })
            .take(max_batch)
            .copied()
            .collect();
        if due_keys.is_empty() {
            return Ok(Vec::new());
        }
        let new_due = now_ms.saturating_add(lease_ms);
        let mut updated_rows = Vec::with_capacity(due_keys.len());
        let mut stale_keys = Vec::new();
        for (old_due, id) in due_keys {
            let Some(mut updated) = self.entries.get(&id).cloned() else {
                stale_keys.push((old_due, id));
                continue;
            };
            updated.next_attempt_at_ms = new_due;
            updated_rows.push((old_due, id, updated));
        }
        for key in stale_keys {
            self.due_index.remove(&key);
        }
        if updated_rows.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(store) = &self.store {
            let batch: Vec<_> = updated_rows.iter().map(|(_, id, e)| (*id, e)).collect();
            store.put_batch(&batch)?;
        }
        let mut out = Vec::with_capacity(updated_rows.len());
        for (old_due, id, updated) in updated_rows {
            self.due_index.remove(&(old_due, id));
            self.due_index.insert((new_due, id));
            self.entries.insert(id, updated.clone());
            out.push(updated);
        }
        Ok(out)
    }

    /// Delete a retry entry from redb and memory after a terminal outcome or
    /// after a replacement attempt has been durably enqueued.
    pub fn ack_remove(&mut self, entry_id: u64) -> crate::Result<()> {
        if let Some(store) = &self.store {
            store.remove_keys(&[entry_id])?;
        }
        if let Some(removed) = self.entries.remove(&entry_id) {
            self.due_index
                .remove(&(removed.next_attempt_at_ms, entry_id));
        }
        Ok(())
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

/// Bounded durable dead-letter queue with claim-before-resolve replay.
pub struct PushDlq {
    store: Option<RedbStore<PushQueueEntry>>,
    entries: VecDeque<PushQueueEntry>,
    next_entry_id: u64,
    max_entries: usize,
    claimed: HashSet<u64>,
}

impl PushDlq {
    /// Open or create `{data_dir}/event_plane/push_dlq.redb`.
    pub fn open(data_dir: &Path) -> crate::Result<Self> {
        Self::open_with_capacity(data_dir, DEFAULT_MAX_ENTRIES)
    }

    /// Open with an explicit capacity bound.
    pub fn open_with_capacity(data_dir: &Path, max_entries: usize) -> crate::Result<Self> {
        let store = RedbStore::open(data_dir, PUSH_DLQ_FILE, PUSH_DLQ_TABLE, "push_dlq")?;
        let loaded = store.load()?;
        Ok(Self {
            store: Some(store),
            entries: loaded.records,
            next_entry_id: loaded.next_key,
            max_entries: max_entries.max(1),
            claimed: HashSet::new(),
        })
    }

    /// Create an in-memory DLQ with the given capacity for unit tests.
    pub fn in_memory(max_entries: usize) -> Self {
        Self {
            store: None,
            entries: VecDeque::new(),
            next_entry_id: 1,
            max_entries: max_entries.max(1),
            claimed: HashSet::new(),
        }
    }

    /// Persist an entry, evicting the oldest unclaimed entries when at capacity.
    pub fn enqueue(&mut self, mut entry: PushQueueEntry) -> crate::Result<u64> {
        let id = self.next_entry_id;
        entry.entry_id = id;
        let mut evicted_ids = Vec::new();
        let mut evicted_positions = Vec::new();
        let mut remaining = self.entries.len();
        for (idx, existing) in self.entries.iter().enumerate() {
            if remaining < self.max_entries {
                break;
            }
            if !self.claimed.contains(&existing.entry_id) {
                evicted_ids.push(existing.entry_id);
                evicted_positions.push(idx);
                remaining = remaining.saturating_sub(1);
            }
        }
        if let Some(store) = &self.store {
            store.put_evicting(id, &entry, &evicted_ids)?;
        }
        for pos in evicted_positions.into_iter().rev() {
            if let Some(evicted) = self.entries.remove(pos) {
                warn!(
                    entry_id = evicted.entry_id,
                    outbox_id = %evicted.outbox_id,
                    "evicted oldest unclaimed push DLQ entry at capacity"
                );
            }
        }
        self.next_entry_id = id.saturating_add(1);
        self.entries.push_back(entry);
        Ok(id)
    }

    /// Persist a batch of DLQ entries in a single redb write transaction,
    /// evicting the oldest unclaimed entries to stay within `max_entries`.
    pub fn enqueue_batch(&mut self, entries: Vec<PushQueueEntry>) -> crate::Result<Vec<u64>> {
        if entries.is_empty() {
            return Ok(Vec::new());
        }
        let mut assigned = Vec::with_capacity(entries.len());
        let mut next_id = self.next_entry_id;
        for mut entry in entries {
            entry.entry_id = next_id;
            assigned.push((next_id, entry));
            next_id = next_id.saturating_add(1);
        }
        let total = self.entries.len().saturating_add(assigned.len());
        let mut excess = total.saturating_sub(self.max_entries);
        let mut evicted_ids = Vec::new();
        let mut evicted_positions = Vec::new();
        if excess > 0 {
            for (idx, existing) in self.entries.iter().enumerate() {
                if excess == 0 {
                    break;
                }
                if !self.claimed.contains(&existing.entry_id) {
                    evicted_ids.push(existing.entry_id);
                    evicted_positions.push(idx);
                    excess = excess.saturating_sub(1);
                }
            }
        }
        if let Some(store) = &self.store {
            let batch: Vec<(u64, &PushQueueEntry)> =
                assigned.iter().map(|(id, e)| (*id, e)).collect();
            store.put_batch_evicting(&batch, &evicted_ids)?;
        }
        for pos in evicted_positions.into_iter().rev() {
            if let Some(evicted) = self.entries.remove(pos) {
                warn!(
                    entry_id = evicted.entry_id,
                    outbox_id = %evicted.outbox_id,
                    "evicted oldest unclaimed push DLQ entry at capacity"
                );
            }
        }
        let mut ids = Vec::with_capacity(assigned.len());
        self.next_entry_id = next_id;
        for (id, entry) in assigned {
            self.entries.push_back(entry);
            ids.push(id);
        }
        Ok(ids)
    }

    /// List entries matching `(database_id, tenant_id)` up to `limit`.
    pub fn list(&self, database_id: u64, tenant_id: u64, limit: usize) -> Vec<PushQueueEntry> {
        self.entries
            .iter()
            .filter(|e| e.database_id == database_id && e.tenant_id == tenant_id)
            .take(limit)
            .cloned()
            .collect()
    }

    /// Claim up to `limit` unresolved, unclaimed entries for `(database_id, tenant_id)`.
    pub fn claim_unresolved(
        &mut self,
        database_id: u64,
        tenant_id: u64,
        limit: usize,
    ) -> Vec<PushQueueEntry> {
        let mut claimed = Vec::new();
        for entry in &self.entries {
            if claimed.len() >= limit {
                break;
            }
            if entry.database_id == database_id
                && entry.tenant_id == tenant_id
                && !entry.resolved
                && !self.claimed.contains(&entry.entry_id)
            {
                self.claimed.insert(entry.entry_id);
                claimed.push(entry.clone());
            }
        }
        claimed
    }

    /// Mark a previously claimed or unresolved entry as resolved in redb and memory.
    pub fn resolve(&mut self, entry_id: u64) -> crate::Result<bool> {
        Ok(self.resolve_batch(&[entry_id])? > 0)
    }

    /// Mark multiple entries as resolved in a single redb write transaction.
    pub fn resolve_batch(&mut self, entry_ids: &[u64]) -> crate::Result<usize> {
        let mut updates = Vec::with_capacity(entry_ids.len());
        for &id in entry_ids {
            if let Some(pos) = self.entries.iter().position(|e| e.entry_id == id) {
                let mut updated = self.entries[pos].clone();
                updated.resolved = true;
                updates.push((pos, id, updated));
            }
        }
        if updates.is_empty() {
            return Ok(0);
        }
        if let Some(store) = &self.store {
            let batch: Vec<_> = updates.iter().map(|(_, id, e)| (*id, e)).collect();
            store.put_batch(&batch)?;
        }
        let count = updates.len();
        for (pos, id, updated) in updates {
            self.entries[pos] = updated;
            self.claimed.remove(&id);
        }
        Ok(count)
    }

    /// Release an in-memory claim so the entry can be claimed or evicted again.
    pub fn release_claim(&mut self, entry_id: u64) {
        self.claimed.remove(&entry_id);
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }
}

#[cfg(test)]
#[path = "dlq_tests.rs"]
mod tests;
