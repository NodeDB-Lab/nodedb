// SPDX-License-Identifier: BUSL-1.1

//! Bounded per-stream event retention buffer.
//!
//! Events are shared `Arc<CdcEvent>` values so fan-out and repeated polls do
//! not deep-clone JSON payloads. Consumer cursors are [`CdcOffset`] values,
//! not bare indexes: sibling events of one write remain independently
//! consumable.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, RwLock};
use std::time::{SystemTime, UNIX_EPOCH};

use super::event::CdcEvent;
use super::offset::CdcOffset;
use super::stream_def::RetentionConfig;

struct BufferInner {
    /// Oldest at front, newest at back. Events are appended in source order.
    events: VecDeque<Arc<CdcEvent>>,
    /// Per-partition high-water-mark position, retained after eviction.
    partition_tails: HashMap<u32, CdcOffset>,
}

/// Per-stream bounded event retention buffer.
pub struct StreamBuffer {
    name: String,
    /// Events and partition high-water marks guarded by a single lock.
    inner: RwLock<BufferInner>,
    /// Monotonic counter bumped whenever a partition is inserted or advances.
    tails_version: std::sync::atomic::AtomicU64,
    retention: RetentionConfig,
    total_pushed: std::sync::atomic::AtomicU64,
    total_evicted: std::sync::atomic::AtomicU64,
    /// Set when the retained events changed since the CDC ledger last
    /// persisted them: an event was inserted, evicted or compacted away.
    changed: std::sync::atomic::AtomicBool,
    /// Wake-up notifier fired after releasing the `inner` write lock when a
    /// new event is inserted.
    notify: Arc<tokio::sync::Notify>,
}

impl StreamBuffer {
    pub fn new(name: String, retention: RetentionConfig) -> Self {
        Self {
            name,
            inner: RwLock::new(BufferInner {
                events: VecDeque::with_capacity((retention.max_events as usize).min(65_536)),
                partition_tails: HashMap::new(),
            }),
            tails_version: std::sync::atomic::AtomicU64::new(0),
            retention,
            total_pushed: std::sync::atomic::AtomicU64::new(0),
            total_evicted: std::sync::atomic::AtomicU64::new(0),
            changed: std::sync::atomic::AtomicBool::new(false),
            notify: Arc::new(tokio::sync::Notify::new()),
        }
    }

    /// Returns a handle to the wake-up notifier fired after new events are
    /// appended and the write lock is released.
    pub fn notifier(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.notify)
    }

    /// Push an event, preserving its supplied composite position.
    ///
    /// Exact `(partition, position)` duplicates are ignored. This makes
    /// durable-topic startup hydration race-safe: a just-committed publication
    /// and its concurrent hydration replay cannot appear twice.
    pub fn push(&self, event: impl Into<Arc<CdcEvent>>) -> u64 {
        let event = event.into();
        let mut inner = self.inner.write().unwrap_or_else(|poisoned| {
            tracing::warn!(stream = %self.name, "StreamBuffer RwLock poisoned, recovering");
            poisoned.into_inner()
        });
        let result = self.push_locked(&mut inner, event);
        drop(inner);
        match result {
            Some(evicted) => {
                self.total_pushed
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                self.notify.notify_waiters();
                evicted
            }
            None => 0,
        }
    }

    /// Insert an event, returning `None` if that exact partition position
    /// already exists.
    ///
    /// Events keep arrival order, and each partition's events keep position
    /// order: an event arriving behind a later position of its own partition
    /// is placed before it. Positions of different partitions are not
    /// comparable in a cluster, where each data group numbers its own log, so
    /// arrival order is what retention evicts by.
    fn push_locked(&self, inner: &mut BufferInner, event: Arc<CdcEvent>) -> Option<u64> {
        let position = event.position();
        let (is_fast_append, tail_changed) = match inner.partition_tails.entry(event.partition) {
            std::collections::hash_map::Entry::Vacant(slot) => {
                slot.insert(position);
                (position > CdcOffset::ZERO, true)
            }
            std::collections::hash_map::Entry::Occupied(mut slot) => {
                if position > *slot.get() {
                    slot.insert(position);
                    (true, true)
                } else {
                    (false, false)
                }
            }
        };
        if tail_changed {
            self.tails_version
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }

        if is_fast_append {
            inner.events.push_back(event);
        } else {
            // Out-of-order replay/hydration: scan from the back for duplicates
            // and the earliest position strictly greater than `position`.
            let mut insert_at = inner.events.len();
            for (idx, current) in inner.events.iter().enumerate().rev() {
                if current.partition == event.partition {
                    let cur_pos = current.position();
                    if cur_pos == position {
                        return None;
                    }
                    if cur_pos > position {
                        insert_at = idx;
                    } else {
                        break;
                    }
                }
            }
            inner.events.insert(insert_at, event);
        }
        self.changed
            .store(true, std::sync::atomic::Ordering::Release);

        // Evict after ordered insertion. Hydrating an older committed event
        // must not displace a newer one merely because it arrived later.
        let mut evicted_this_push = 0;
        while inner.events.len() as u64 > self.retention.max_events {
            inner.events.pop_front();
            evicted_this_push += 1;
        }

        if self.retention.max_age_secs > 0 && !inner.events.is_empty() {
            let now_ms = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis() as u64;
            let cutoff_ms = now_ms.saturating_sub(self.retention.max_age_secs.saturating_mul(1000));
            while inner
                .events
                .front()
                .is_some_and(|current| current.event_time < cutoff_ms)
            {
                inner.events.pop_front();
                evicted_this_push += 1;
            }
        }
        if evicted_this_push > 0 {
            self.total_evicted
                .fetch_add(evicted_this_push, std::sync::atomic::Ordering::Relaxed);
        }
        Some(evicted_this_push)
    }

    /// Latest observed composite position per partition, including evicted
    /// events. This is the source of truth for `COMMIT OFFSETS`.
    pub fn partition_tails(&self) -> HashMap<u32, CdcOffset> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .partition_tails
            .clone()
    }

    /// Return a cloned `partition_tails` map only when `tails_version` has
    /// advanced past `*seen_version`, updating `*seen_version` under the lock.
    pub fn partition_tails_if_changed(
        &self,
        seen_version: &mut u64,
    ) -> Option<HashMap<u32, CdcOffset>> {
        let current = self
            .tails_version
            .load(std::sync::atomic::Ordering::Acquire);
        if current == *seen_version {
            return None;
        }
        let inner = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *seen_version = self
            .tails_version
            .load(std::sync::atomic::Ordering::Acquire);
        Some(inner.partition_tails.clone())
    }

    /// The retained event of one partition with the highest position. Events
    /// are kept in position order, so it is the partition's last event.
    pub fn partition_tail_event(&self, partition_id: u32) -> Option<Arc<CdcEvent>> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .events
            .iter()
            .rev()
            .find(|event| event.partition == partition_id)
            .cloned()
    }

    /// Read events strictly after one composite position.
    pub fn read_from(&self, from: CdcOffset, limit: usize) -> Vec<Arc<CdcEvent>> {
        let inner = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .events
            .iter()
            .filter(|event| event.position() > from)
            .take(limit)
            .cloned()
            .collect()
    }

    /// Read a partition strictly after its committed composite position.
    pub fn read_partition_from(
        &self,
        partition_id: u32,
        from: CdcOffset,
        limit: usize,
    ) -> Vec<Arc<CdcEvent>> {
        let inner = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .events
            .iter()
            .filter(|event| event.partition == partition_id && event.position() > from)
            .take(limit)
            .cloned()
            .collect()
    }

    /// Read across partitions, applying each partition's committed position
    /// independently. A global minimum cursor would redeliver already-acked
    /// events from other partitions and can starve a sibling behind `LIMIT`.
    pub fn read_after_partition_offsets(
        &self,
        offsets: &HashMap<u32, CdcOffset>,
        limit: usize,
    ) -> Vec<Arc<CdcEvent>> {
        let inner = self
            .inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .events
            .iter()
            .filter(|event| {
                event.position()
                    > offsets
                        .get(&event.partition)
                        .copied()
                        .unwrap_or(CdcOffset::ZERO)
            })
            .take(limit)
            .cloned()
            .collect()
    }

    /// Compact by key field, retaining the latest event for every key.
    pub fn compact(&self, key_field: &str, tombstone_grace_secs: u64) -> u32 {
        let mut inner = self.inner.write().unwrap_or_else(|poisoned| {
            tracing::warn!(stream = %self.name, "StreamBuffer RwLock poisoned during compact, recovering");
            poisoned.into_inner()
        });
        let events = &mut inner.events;
        let before = events.len();
        let cutoff_ms = (SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64)
            .saturating_sub(tombstone_grace_secs * 1000);
        let mut latest: HashMap<String, (usize, CdcOffset)> = HashMap::new();
        for (index, event) in events.iter().enumerate() {
            let position = event.position();
            latest
                .entry(extract_key_value(event, key_field))
                .and_modify(|current| {
                    if position > current.1 {
                        *current = (index, position);
                    }
                })
                .or_insert((index, position));
        }
        let mut kept = VecDeque::with_capacity(events.len());
        for (index, event) in events.drain(..).enumerate() {
            let key = extract_key_value(&event, key_field);
            let is_latest = latest
                .get(&key)
                .is_some_and(|(latest_index, _)| *latest_index == index);
            if is_latest && !(event.op == "DELETE" && event.event_time < cutoff_ms) {
                kept.push_back(event);
            }
        }
        *events = kept;
        let removed = (before - events.len()) as u32;
        if removed > 0 {
            self.changed
                .store(true, std::sync::atomic::Ordering::Release);
            self.total_evicted
                .fetch_add(removed as u64, std::sync::atomic::Ordering::Relaxed);
        }
        removed
    }

    pub fn len(&self) -> usize {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .events
            .len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    pub fn earliest_offset(&self) -> Option<CdcOffset> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .events
            .iter()
            .map(|event| event.position())
            .min()
    }

    pub fn latest_offset(&self) -> Option<CdcOffset> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .events
            .iter()
            .map(|event| event.position())
            .max()
    }

    pub fn total_pushed(&self) -> u64 {
        self.total_pushed.load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn total_evicted(&self) -> u64 {
        self.total_evicted
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    /// Clear the changed flag, and return whether it was set. The CDC ledger
    /// calls this before it reads [`Self::snapshot`], so a change made after
    /// the read sets the flag again.
    pub fn take_changed(&self) -> bool {
        self.changed
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    /// Mark the retained events changed again, after a flush that took the
    /// flag did not persist them.
    pub fn mark_changed(&self) {
        self.changed
            .store(true, std::sync::atomic::Ordering::Release);
    }

    /// Every retained event, oldest first.
    pub fn snapshot(&self) -> Vec<Arc<CdcEvent>> {
        self.inner
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .events
            .iter()
            .cloned()
            .collect()
    }
}

fn extract_key_value(event: &CdcEvent, key_field: &str) -> String {
    if let Some(object) = event
        .new_value
        .as_ref()
        .or(event.old_value.as_ref())
        .and_then(serde_json::Value::as_object)
        && let Some(value) = object.get(key_field)
    {
        return match value {
            serde_json::Value::String(value) => value.clone(),
            value => value.to_string(),
        };
    }
    tracing::warn!(collection = %event.collection, row_id = %event.row_id, key_field, "compaction key field not found in event, falling back to row_id");
    event.row_id.clone()
}

#[cfg(test)]
#[path = "buffer_tests.rs"]
mod tests;
