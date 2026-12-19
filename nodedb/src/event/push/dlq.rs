// SPDX-License-Identifier: BUSL-1.1

//! Redb-backed retry queue and dead-letter queue for FCM push notifications.
//!
//! Both queues store [`PushQueueEntry`] records keyed by a monotonic `u64`
//! `entry_id`. Neither queue ever stores raw `fcm_token` values: on retry, the
//! worker re-fetches active tokens from `_push_devices`.

use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::path::Path;
use std::sync::Mutex;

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
}

impl PushQueues {
    /// Open both `push_retry.redb` and `push_dlq.redb` under `{data_dir}/event_plane/`.
    pub fn open(data_dir: &Path) -> crate::Result<Self> {
        let retry_queue = PushRetryQueue::open(data_dir)?;
        let dlq = PushDlq::open(data_dir)?;
        Ok(Self {
            retry_queue: Mutex::new(retry_queue),
            dlq: Mutex::new(dlq),
        })
    }

    /// Construct in-memory queues for unit tests.
    pub fn in_memory() -> Self {
        Self {
            retry_queue: Mutex::new(PushRetryQueue::in_memory()),
            dlq: Mutex::new(PushDlq::in_memory(DEFAULT_MAX_ENTRIES)),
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
        let new_due = now_ms.saturating_add(lease_ms);
        let mut out = Vec::with_capacity(due_keys.len());
        for (old_due, id) in due_keys {
            let Some(mut updated) = self.entries.get(&id).cloned() else {
                self.due_index.remove(&(old_due, id));
                continue;
            };
            updated.next_attempt_at_ms = new_due;
            if let Some(store) = &self.store {
                store.put(id, &updated)?;
            }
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
        let Some(pos) = self.entries.iter().position(|e| e.entry_id == entry_id) else {
            return Ok(false);
        };
        let mut updated = self.entries[pos].clone();
        updated.resolved = true;
        if let Some(store) = &self.store {
            store.put(entry_id, &updated)?;
        }
        self.entries[pos] = updated;
        self.claimed.remove(&entry_id);
        Ok(true)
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
mod tests {
    use super::*;

    fn sample_entry(outbox_id: &str, target_key: &str, next_attempt_at_ms: u64) -> PushQueueEntry {
        PushQueueEntry {
            entry_id: 0,
            database_id: 1,
            tenant_id: 7,
            outbox_id: outbox_id.to_string(),
            target_key: target_key.to_string(),
            user_id: Some("u1".to_string()),
            title: "Hello".to_string(),
            body: "World".to_string(),
            data: vec![("k".to_string(), "v".to_string())],
            image_url: None,
            click_action: None,
            ttl_secs: 3600,
            priority: "high".to_string(),
            collapse_key: None,
            error_code: "UNAVAILABLE".to_string(),
            attempts: 1,
            next_attempt_at_ms,
            created_at_ms: 1000,
            resolved: false,
        }
    }

    #[test]
    fn retry_queue_orders_by_due_timestamp_and_persists_across_reopen() {
        let dir = tempfile::tempdir().expect("tempdir");
        {
            let mut q = PushRetryQueue::open(dir.path()).expect("open");
            q.enqueue(sample_entry("o1", "t1", 3000)).expect("enq 1");
            q.enqueue(sample_entry("o2", "t2", 1000)).expect("enq 2");
            q.enqueue(sample_entry("o3", "t3", 2000)).expect("enq 3");
            assert_eq!(q.len(), 3);
        }
        let mut q = PushRetryQueue::open(dir.path()).expect("reopen");
        assert_eq!(q.len(), 3);
        let due = q.take_due(2000, 10).expect("take_due");
        assert_eq!(due.len(), 2);
        assert_eq!(due[0].outbox_id, "o2");
        assert_eq!(due[1].outbox_id, "o3");
        assert_eq!(q.len(), 1);
    }

    #[test]
    fn dlq_bounds_eviction_and_supports_claim_resolve_and_release() {
        let mut dlq = PushDlq::in_memory(2);
        let id1 = dlq.enqueue(sample_entry("o1", "t1", 0)).expect("enq 1");
        let id2 = dlq.enqueue(sample_entry("o2", "t2", 0)).expect("enq 2");
        // Claim id1 so eviction skips it and evicts id2 instead.
        let claimed = dlq.claim_unresolved(1, 7, 1);
        assert_eq!(claimed.len(), 1);
        assert_eq!(claimed[0].entry_id, id1);

        let _id3 = dlq.enqueue(sample_entry("o3", "t3", 0)).expect("enq 3");
        let listed = dlq.list(1, 7, 10);
        assert_eq!(listed.len(), 2);
        assert!(listed.iter().any(|e| e.entry_id == id1));
        assert!(!listed.iter().any(|e| e.entry_id == id2));

        dlq.release_claim(id1);
        let re_claimed = dlq.claim_unresolved(1, 7, 1);
        assert_eq!(re_claimed[0].entry_id, id1);

        assert!(dlq.resolve(id1).expect("resolve"));
        let unresolved = dlq.claim_unresolved(1, 7, 10);
        assert_eq!(unresolved.len(), 1);
        assert_eq!(unresolved[0].outbox_id, "o3");
    }

    #[test]
    fn queue_entry_msgpack_never_contains_fcm_token() {
        let entry = sample_entry("o1", "t1", 1000);
        let bytes = zerompk::to_msgpack_vec(&entry).expect("encode");
        let text = String::from_utf8_lossy(&bytes);
        assert!(!text.contains("fcm_token"));
    }

    #[test]
    fn retry_queue_lease_retains_across_reopen_and_ack_removes() {
        let dir = tempfile::tempdir().expect("tempdir");
        let id = {
            let mut q = PushRetryQueue::open(dir.path()).expect("open");
            let id = q.enqueue(sample_entry("o1", "t1", 1000)).expect("enq");
            let leased = q.peek_due_and_lease(1000, 5000, 10).expect("lease");
            assert_eq!(leased.len(), 1);
            assert_eq!(leased[0].entry_id, id);
            assert_eq!(leased[0].next_attempt_at_ms, 6000);
            // Still present while leased, not immediately due again.
            assert_eq!(q.len(), 1);
            assert!(
                q.peek_due_and_lease(5999, 5000, 10)
                    .expect("not due")
                    .is_empty()
            );
            id
        };
        // Simulate crash before ack_remove: reopen sees the entry again.
        let mut q = PushRetryQueue::open(dir.path()).expect("reopen");
        assert_eq!(q.len(), 1);
        assert!(
            q.peek_due_and_lease(5999, 5000, 10)
                .expect("not due")
                .is_empty()
        );
        let re_leased = q
            .peek_due_and_lease(6000, 5000, 10)
            .expect("due after lease");
        assert_eq!(re_leased.len(), 1);
        assert_eq!(re_leased[0].entry_id, id);
        // Acknowledge deletes cleanly from redb + memory.
        q.ack_remove(id).expect("ack_remove");
        assert!(q.is_empty());
        drop(q);
        let q = PushRetryQueue::open(dir.path()).expect("reopen after ack");
        assert!(q.is_empty());
    }
}
