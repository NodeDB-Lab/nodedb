// SPDX-License-Identifier: BUSL-1.1

//! Durable redb-backed retry queue for FCM push notifications.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use redb::TableDefinition;

use super::dlq::PushQueueEntry;
use crate::event::redb_store::RedbStore;

/// redb table: monotonic `entry_id` -> MessagePack `PushQueueEntry`.
const PUSH_RETRY_TABLE: TableDefinition<u64, &[u8]> = TableDefinition::new("push_retry");
const PUSH_RETRY_FILE: &str = "push_retry.redb";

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

    /// Delete a batch of retry entries from redb and memory (e.g. rollback after failed DLQ resolve).
    pub fn remove_batch(&mut self, entry_ids: &[u64]) -> crate::Result<()> {
        if entry_ids.is_empty() {
            return Ok(());
        }
        if let Some(store) = &self.store {
            store.remove_keys(entry_ids)?;
        }
        for &entry_id in entry_ids {
            if let Some(removed) = self.entries.remove(&entry_id) {
                self.due_index
                    .remove(&(removed.next_attempt_at_ms, entry_id));
            }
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
