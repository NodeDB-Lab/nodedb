// SPDX-License-Identifier: BUSL-1.1

//! Per-tenant in-flight accounting and the fair-share cap it derives.
//!
//! Each tenant with a request in flight is active. The cap is the dispatcher's
//! total capacity divided by the active tenant count, at least two. The cap
//! moves only when a tenant turns active or idle. A move gates new admissions
//! only: a request already admitted keeps its slot until it is answered.

use std::collections::HashMap;

/// Smallest per-tenant cap. One slot will serialize every request a tenant
/// sends, so the floor keeps one request in flight while the next one queues.
const MIN_TENANT_CAP: u32 = 2;

/// A tenant held at its in-flight cap.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct TenantAtCap {
    pub(super) inflight: u32,
    pub(super) cap: u32,
}

/// In-flight counts per tenant, the request-to-tenant map, and the cap.
#[derive(Debug)]
pub(super) struct TenantInflight {
    /// In-flight count of every active tenant. A tenant at zero has no entry.
    by_tenant: HashMap<u64, u32>,
    /// The tenant of every admitted request not yet answered.
    request_tenant: HashMap<u64, u64>,
    /// Requests the dispatcher holds across every core.
    total_capacity: u32,
    /// Most requests one tenant can hold in flight. Zero means no cap, which
    /// holds only for a dispatcher with no capacity.
    cap: u32,
}

impl TenantInflight {
    /// Accounting for a dispatcher that holds `total_capacity` requests.
    pub(super) fn new(total_capacity: u32) -> Self {
        Self {
            by_tenant: HashMap::new(),
            request_tenant: HashMap::new(),
            total_capacity,
            cap: total_capacity,
        }
    }

    /// The refusal for one more request of `tenant_id`, when it is at its cap.
    pub(super) fn at_cap(&self, tenant_id: u64) -> Option<TenantAtCap> {
        if self.cap == 0 {
            return None;
        }
        let inflight = self.inflight(tenant_id);
        (inflight >= self.cap).then_some(TenantAtCap {
            inflight,
            cap: self.cap,
        })
    }

    /// Count `request_id` in flight for `tenant_id`. A tenant that turns
    /// active lowers the cap of every tenant.
    pub(super) fn admit(&mut self, tenant_id: u64, request_id: u64) {
        let count = self.by_tenant.entry(tenant_id).or_insert(0);
        *count += 1;
        let turned_active = *count == 1;
        self.request_tenant.insert(request_id, tenant_id);
        if turned_active {
            self.recalculate_cap();
        }
    }

    /// Release the slot `request_id` holds. Returns `true` when a slot was
    /// freed. A tenant that turns idle raises the cap of every other tenant.
    pub(super) fn release(&mut self, request_id: u64) -> bool {
        let Some(tenant_id) = self.request_tenant.remove(&request_id) else {
            return false;
        };
        let Some(count) = self.by_tenant.get_mut(&tenant_id) else {
            return false;
        };
        *count = count.saturating_sub(1);
        if *count == 0 {
            self.by_tenant.remove(&tenant_id);
            self.recalculate_cap();
        }
        true
    }

    /// Requests `tenant_id` holds in flight.
    pub(super) fn inflight(&self, tenant_id: u64) -> u32 {
        self.by_tenant.get(&tenant_id).copied().unwrap_or(0)
    }

    /// The tenant of `request_id`, while it is in flight.
    #[cfg(test)]
    pub(super) fn tenant_of(&self, request_id: u64) -> Option<u64> {
        self.request_tenant.get(&request_id).copied()
    }

    /// The current per-tenant cap.
    #[cfg(test)]
    pub(super) fn cap(&self) -> u32 {
        self.cap
    }

    /// Set the cap to the total capacity split across the active tenants.
    fn recalculate_cap(&mut self) {
        if self.total_capacity == 0 {
            return;
        }
        let active = u32::try_from(self.by_tenant.len())
            .unwrap_or(u32::MAX)
            .max(1);
        self.cap = (self.total_capacity / active).max(MIN_TENANT_CAP);
    }
}

#[cfg(test)]
#[path = "tenant_inflight_tests.rs"]
mod tests;
