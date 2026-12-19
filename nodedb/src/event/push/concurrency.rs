// SPDX-License-Identifier: BUSL-1.1

//! Global and per-tenant concurrency limiting for outbound FCM dispatches.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use tokio::sync::Semaphore;

/// Global concurrent outbound FCM requests across all tenants.
pub const GLOBAL_CONCURRENCY_LIMIT: usize = 256;
/// Concurrent outbound FCM requests per `(database_id, tenant_id)`.
pub const TENANT_CONCURRENCY_LIMIT: usize = 32;

/// Guard returned by [`PushConcurrency::acquire`].
///
/// Drops the per-tenant permit before pruning idle entries from the tenant map.
pub struct PushConcurrencyGuard<'a> {
    tenant_permit: Option<tokio::sync::OwnedSemaphorePermit>,
    _global_permit: tokio::sync::OwnedSemaphorePermit,
    tenants: &'a Mutex<HashMap<(u64, u64), Arc<Semaphore>>>,
    key: (u64, u64),
}

impl Drop for PushConcurrencyGuard<'_> {
    fn drop(&mut self) {
        // Release the tenant permit first so its internal Arc refcount drops.
        drop(self.tenant_permit.take());
        if let Ok(mut map) = self.tenants.lock()
            && map
                .get(&self.key)
                .is_some_and(|sem| Arc::strong_count(sem) == 1)
        {
            map.remove(&self.key);
        }
    }
}

/// Per-scope concurrency limiter enforcing global (256) and per-tenant (32) bounds.
pub struct PushConcurrency {
    global: Arc<Semaphore>,
    tenants: Mutex<HashMap<(u64, u64), Arc<Semaphore>>>,
}

impl Default for PushConcurrency {
    fn default() -> Self {
        Self::new()
    }
}

impl PushConcurrency {
    pub fn new() -> Self {
        Self {
            global: Arc::new(Semaphore::new(GLOBAL_CONCURRENCY_LIMIT)),
            tenants: Mutex::new(HashMap::new()),
        }
    }

    pub async fn acquire(
        &self,
        database_id: u64,
        tenant_id: u64,
    ) -> Option<PushConcurrencyGuard<'_>> {
        let key = (database_id, tenant_id);
        let tenant_sem = {
            let mut map = self.tenants.lock().ok()?;
            Arc::clone(
                map.entry(key)
                    .or_insert_with(|| Arc::new(Semaphore::new(TENANT_CONCURRENCY_LIMIT))),
            )
        };
        // Acquire tenant permit FIRST so a saturated tenant cannot hoard global permits.
        let tenant_permit = tenant_sem.acquire_owned().await.ok();
        let Some(tenant_permit) = tenant_permit else {
            if let Ok(mut map) = self.tenants.lock()
                && map.get(&key).is_some_and(|sem| Arc::strong_count(sem) == 1)
            {
                map.remove(&key);
            }
            return None;
        };
        let global_permit = match Arc::clone(&self.global).acquire_owned().await {
            Ok(p) => p,
            Err(_) => {
                drop(tenant_permit);
                if let Ok(mut map) = self.tenants.lock()
                    && map.get(&key).is_some_and(|sem| Arc::strong_count(sem) == 1)
                {
                    map.remove(&key);
                }
                return None;
            }
        };
        Some(PushConcurrencyGuard {
            tenant_permit: Some(tenant_permit),
            _global_permit: global_permit,
            tenants: &self.tenants,
            key,
        })
    }
}
