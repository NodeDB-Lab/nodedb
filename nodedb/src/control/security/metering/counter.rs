// SPDX-License-Identifier: BUSL-1.1

//! Per-core atomic usage counters with periodic flush.
//!
//! Each Data Plane core has its own set of counters (no contention).
//! Periodically flushed to the Control Plane `_system.usage` store.

use std::collections::HashMap;
use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::sync::RwLock;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use super::access::UsageAccess;

/// High-watermark cap on distinct per-interval metering buckets.
///
/// `drain()` clears the bucket table on every flush interval, so normal traffic
/// naturally reclaims idle keys. If cardinality explodes within a single drain
/// interval past this cap, tokens for additional new keys fold into an overflow
/// sentinel bucket instead of growing memory unboundedly or dropping billing.
pub const MAX_USAGE_BUCKETS: usize = 65_536;

/// A single metering event with dimension values.
#[derive(Debug, Clone)]
pub struct UsageEvent {
    pub auth_user_id: String,
    pub org_id: String,
    pub tenant_id: u64,
    pub collection: String,
    pub engine: String,
    pub operation: String,
    pub access: UsageAccess,
    pub tokens: u64,
    pub timestamp_secs: u64,
}

/// Aggregation key for bucketing usage events.
#[derive(Debug, Clone, Hash, PartialEq, Eq)]
struct BucketKey {
    auth_user_id: String,
    org_id: String,
    tenant_id: u64,
    collection: String,
    engine: String,
    operation: String,
    access: UsageAccess,
}

impl BucketKey {
    /// Compare against an event's dimension fields without cloning either side.
    fn matches(&self, event: &UsageEvent) -> bool {
        self.auth_user_id == event.auth_user_id
            && self.org_id == event.org_id
            && self.tenant_id == event.tenant_id
            && self.collection == event.collection
            && self.engine == event.engine
            && self.operation == event.operation
            && self.access == event.access
    }
}

/// Hash an event's dimension tuple without allocating (no `BucketKey` clone).
/// Used as the map key so the hot path can look up an existing bucket from
/// borrowed fields; the owned `BucketKey` is only materialized on insert.
fn dimension_hash(event: &UsageEvent) -> u64 {
    let mut hasher = DefaultHasher::new();
    event.auth_user_id.hash(&mut hasher);
    event.org_id.hash(&mut hasher);
    event.tenant_id.hash(&mut hasher);
    event.collection.hash(&mut hasher);
    event.engine.hash(&mut hasher);
    event.operation.hash(&mut hasher);
    event.access.hash(&mut hasher);
    hasher.finish()
}

/// One aggregation bucket: the owned dimension key plus its running total.
struct Bucket {
    key: BucketKey,
    counter: AtomicU64,
}

#[derive(Default)]
struct BucketTable {
    map: HashMap<u64, Vec<Bucket>>,
    len: usize,
}

/// Per-core usage counter that aggregates events into buckets.
pub struct UsageCounter {
    /// Aggregated token counts, keyed by a hash of the dimension tuple.
    /// A `Vec` chain per hash absorbs the (rare) 64-bit hash collision
    /// without ever misattributing tokens across distinct dimension keys.
    buckets: RwLock<BucketTable>,
    /// Maximum distinct buckets retained within a single drain interval.
    max_buckets: usize,
    /// Total tokens metered since last flush.
    total_tokens: AtomicU64,
    /// Read tokens folded into the overflow sentinel since last flush because
    /// distinct bucket cardinality exceeded `max_buckets`.
    overflow_read_tokens: AtomicU64,
    /// The write tokens folded the same way. The two have separate sentinels,
    /// so an overflowed write still counts as a write.
    overflow_write_tokens: AtomicU64,
    /// Number of events folded into the overflow sentinel (cumulative).
    overflow_events: AtomicU64,
    /// Suppresses repeated warning logs within a single saturated interval.
    warned_interval_overflow: AtomicBool,
}

impl UsageCounter {
    pub fn new() -> Self {
        Self::with_max_buckets(MAX_USAGE_BUCKETS)
    }

    /// Construct a counter with a custom per-interval bucket high-watermark.
    pub fn with_max_buckets(max_buckets: usize) -> Self {
        Self {
            buckets: RwLock::new(BucketTable::default()),
            max_buckets,
            total_tokens: AtomicU64::new(0),
            overflow_read_tokens: AtomicU64::new(0),
            overflow_write_tokens: AtomicU64::new(0),
            overflow_events: AtomicU64::new(0),
            warned_interval_overflow: AtomicBool::new(false),
        }
    }

    /// Record a usage event. Lock-free (read-lock only, no allocation) on
    /// the hot path where the bucket already exists; the owned `BucketKey`
    /// (5 `String` clones) is built only on the slow path that inserts a
    /// brand-new bucket.
    pub fn record(&self, event: &UsageEvent) {
        let hash = dimension_hash(event);

        // Fast path: bucket exists, atomic add, zero allocation.
        {
            let table = self.buckets.read().unwrap_or_else(|p| p.into_inner());
            if let Some(chain) = table.map.get(&hash)
                && let Some(bucket) = chain.iter().find(|b| b.key.matches(event))
            {
                bucket.counter.fetch_add(event.tokens, Ordering::Relaxed);
                self.total_tokens.fetch_add(event.tokens, Ordering::Relaxed);
                return;
            }
        }

        // Slow path: bucket didn't exist (or hash collided with a different
        // key) — build the owned key and insert unless at interval cap.
        let key = BucketKey {
            auth_user_id: event.auth_user_id.clone(),
            org_id: event.org_id.clone(),
            tenant_id: event.tenant_id,
            collection: event.collection.clone(),
            engine: event.engine.clone(),
            operation: event.operation.clone(),
            access: event.access,
        };

        let mut table = self.buckets.write().unwrap_or_else(|p| p.into_inner());
        if let Some(chain) = table.map.get_mut(&hash)
            && let Some(bucket) = chain.iter().find(|b| b.key == key)
        {
            bucket.counter.fetch_add(event.tokens, Ordering::Relaxed);
            self.total_tokens.fetch_add(event.tokens, Ordering::Relaxed);
            return;
        }

        if table.len >= self.max_buckets {
            self.overflow_tokens(event.access)
                .fetch_add(event.tokens, Ordering::Relaxed);
            self.overflow_events.fetch_add(1, Ordering::Relaxed);
            self.total_tokens.fetch_add(event.tokens, Ordering::Relaxed);
            if !self.warned_interval_overflow.swap(true, Ordering::Relaxed) {
                tracing::warn!(
                    max_buckets = self.max_buckets,
                    "usage counter reached per-interval bucket cap; aggregating overflow tokens into sentinel bucket"
                );
            }
            return;
        }

        table.map.entry(hash).or_default().push(Bucket {
            key,
            counter: AtomicU64::new(event.tokens),
        });
        table.len += 1;
        self.total_tokens.fetch_add(event.tokens, Ordering::Relaxed);
    }

    /// Drain all accumulated counters for flushing to the store.
    /// Returns aggregated events, clears all tracked buckets so idle keys are
    /// reclaimed, and resets counters to zero.
    pub fn drain(&self) -> Vec<UsageEvent> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let (drained, overflow) = {
            let mut table = self.buckets.write().unwrap_or_else(|p| p.into_inner());
            let drained = std::mem::take(&mut *table);
            let overflow = [UsageAccess::Read, UsageAccess::Write].map(|access| {
                let tokens = self.overflow_tokens(access).swap(0, Ordering::Relaxed);
                (access, tokens)
            });
            self.warned_interval_overflow
                .store(false, Ordering::Relaxed);
            self.total_tokens.store(0, Ordering::Relaxed);
            (drained, overflow)
        };

        let mut events = Vec::with_capacity(drained.len.saturating_add(overflow.len()));

        for (_hash, chain) in drained.map {
            for bucket in chain {
                let tokens = bucket.counter.into_inner();
                if tokens > 0 {
                    events.push(UsageEvent {
                        auth_user_id: bucket.key.auth_user_id,
                        org_id: bucket.key.org_id,
                        tenant_id: bucket.key.tenant_id,
                        collection: bucket.key.collection,
                        engine: bucket.key.engine,
                        operation: bucket.key.operation,
                        access: bucket.key.access,
                        tokens,
                        timestamp_secs: now,
                    });
                }
            }
        }

        for (access, tokens) in overflow {
            if tokens == 0 {
                continue;
            }
            events.push(UsageEvent {
                auth_user_id: "__overflow__".into(),
                org_id: "__overflow__".into(),
                tenant_id: 0,
                collection: "__overflow__".into(),
                engine: "unknown".into(),
                operation: "overflow".into(),
                access,
                tokens,
                timestamp_secs: now,
            });
        }

        events
    }

    /// The overflow total `access` folds into.
    fn overflow_tokens(&self, access: UsageAccess) -> &AtomicU64 {
        match access {
            UsageAccess::Read => &self.overflow_read_tokens,
            UsageAccess::Write => &self.overflow_write_tokens,
        }
    }

    /// Total tokens metered since last flush.
    pub fn total_tokens(&self) -> u64 {
        self.total_tokens.load(Ordering::Relaxed)
    }

    /// Number of resident buckets currently tracked in the active interval.
    pub fn bucket_count(&self) -> usize {
        self.buckets.read().unwrap_or_else(|p| p.into_inner()).len
    }

    /// Cumulative number of events folded into the overflow sentinel bucket.
    pub fn overflow_events(&self) -> u64 {
        self.overflow_events.load(Ordering::Relaxed)
    }
}

impl Default for UsageCounter {
    fn default() -> Self {
        Self::new()
    }
}

/// Spawn the periodic usage flush task.
pub fn spawn_flush_task(
    counter: std::sync::Arc<UsageCounter>,
    store: std::sync::Arc<super::store::UsageStore>,
    interval_secs: u64,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker =
            tokio::time::interval(std::time::Duration::from_secs(interval_secs.max(10)));
        ticker.tick().await; // Skip first immediate tick.
        loop {
            ticker.tick().await;
            let events = counter.drain();
            if !events.is_empty() {
                store.ingest(events);
            }
        }
    })
}

#[cfg(test)]
#[path = "counter_tests.rs"]
mod tests;
