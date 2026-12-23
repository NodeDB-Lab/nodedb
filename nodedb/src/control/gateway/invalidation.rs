// SPDX-License-Identifier: BUSL-1.1

//! DDL invalidation hook for the gateway plan cache.
//!
//! `PlanCacheInvalidator` is stored on `SharedState` and called from the
//! metadata applier's post-apply path whenever a descriptor (collection,
//! trigger, etc.) is successfully committed.
//!
//! # Design
//!
//! The invalidator is an `Arc<PlanCacheInvalidator>` so it can be installed
//! on `SharedState` before the `PlanCache` is constructed and shared with
//! the gateway without a circular dependency. It wraps the cache in a
//! `Weak<PlanCache>` so the cache can be dropped independently.

use std::sync::{Arc, Weak};

use tracing::debug;

use super::plan_cache::PlanCache;

/// Callback object stored on `SharedState.gateway_invalidator`.
///
/// Called from `catalog_entry::post_apply` after every DDL commit that
/// mutates a descriptor. The call is synchronous and low-overhead — it
/// only acquires a `Mutex<VecDeque>` and drops entries matching `name`.
pub struct PlanCacheInvalidator {
    cache: Weak<PlanCache>,
}

impl PlanCacheInvalidator {
    /// Construct from a weak reference to the plan cache.
    pub fn new(cache: &Arc<PlanCache>) -> Self {
        Self {
            cache: Arc::downgrade(cache),
        }
    }

    /// Evict all cache entries whose version set references `name` at any
    /// version other than `new_version`.
    ///
    /// No-op if the plan cache has been dropped.
    pub fn invalidate(
        &self,
        name: &str,
        new_stamp: crate::control::planner::descriptor_set::DescriptorStamp,
    ) {
        if let Some(cache) = self.cache.upgrade() {
            debug!(
                collection = name,
                new_version = new_stamp.version,
                "gateway plan cache: invalidating entries for descriptor"
            );
            cache.invalidate_descriptor(name, new_stamp);
        }
    }

    /// Evict every cache entry.
    ///
    /// No-op if the plan cache has been dropped.
    pub fn invalidate_all(&self) {
        if let Some(cache) = self.cache.upgrade() {
            debug!("gateway plan cache: invalidating every entry");
            cache.clear();
        }
    }
}

#[cfg(test)]
#[path = "invalidation_tests.rs"]
mod tests;
