// SPDX-License-Identifier: BUSL-1.1

//! Per-tenant WASM quota enforcement.
//!
//! [`WasmQuotaEnforcer::reserve`] runs before a call. It takes one invocation
//! and the call's whole fuel budget from the tenant's quota under one lock, so
//! concurrent calls cannot pass the same remaining quota.
//! [`WasmQuotaEnforcer::settle`] runs after it and returns the unused fuel.
//!
//! Per-call fuel is a hard cap that wasmtime enforces, see [`super::fuel`].

use std::collections::HashMap;
use std::sync::Mutex;

use crate::types::{DatabaseId, TenantId};

/// Quota limits applied per tenant.
///
/// `None` means unlimited for that dimension.
#[derive(Debug, Clone, Default)]
pub struct QuotaLimits {
    /// Maximum total invocations (across all functions, all time). `None` = unlimited.
    pub max_invocations: Option<u64>,
    /// Maximum total fuel consumed (across all functions, all time). `None` = unlimited.
    pub max_fuel: Option<u64>,
}

/// Usage counters.
#[derive(Debug, Clone, Copy, Default)]
pub struct FunctionUsage {
    /// Total invocations.
    pub invocations: u64,
    /// Total fuel consumed, with the budget of each running call included.
    pub fuel_consumed: u64,
}

/// Quota taken for one call. Give it back to [`WasmQuotaEnforcer::settle`]. A
/// dropped reservation keeps the whole budget charged.
#[derive(Debug)]
#[must_use]
pub struct QuotaReservation {
    tenant_id: TenantId,
    database_id: DatabaseId,
    function: String,
    fuel_budget: u64,
    /// The [`Usage::window`] the budget was charged to.
    window: u64,
}

#[derive(Default)]
struct Usage {
    /// Counts the resets. A reservation of an earlier window has nothing to
    /// return: its charge went with the reset.
    window: u64,
    by_tenant: HashMap<TenantId, FunctionUsage>,
    by_function: HashMap<(TenantId, DatabaseId, String), FunctionUsage>,
}

/// Per-tenant WASM quota enforcer.
#[derive(Default)]
pub struct WasmQuotaEnforcer {
    usage: Mutex<Usage>,
    /// Default limits when no per-tenant override is set.
    default_limits: QuotaLimits,
    /// Per-tenant limit overrides (set via admin DDL or config).
    tenant_limits: Mutex<HashMap<TenantId, QuotaLimits>>,
}

impl WasmQuotaEnforcer {
    pub fn new(default_limits: QuotaLimits) -> Self {
        Self {
            default_limits,
            ..Self::default()
        }
    }

    /// Override the quota limits for a specific tenant.
    pub fn set_tenant_limits(&self, tenant_id: TenantId, limits: QuotaLimits) {
        self.tenant_limits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(tenant_id, limits);
    }

    /// Take one invocation and `fuel_budget` from the tenant's quota, or refuse.
    pub fn reserve(
        &self,
        tenant_id: TenantId,
        database_id: DatabaseId,
        function: &str,
        fuel_budget: u64,
    ) -> crate::Result<QuotaReservation> {
        let limits = self.limits_for(tenant_id);
        let mut guard = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        // One reborrow, so the two maps borrow as separate fields.
        let usage = &mut *guard;
        let held = usage.by_tenant.get(&tenant_id).copied().unwrap_or_default();

        if let Some(max) = limits.max_invocations
            && held.invocations >= max
        {
            return Err(exceeded(function, "invocation", max, tenant_id));
        }
        if let Some(max) = limits.max_fuel
            && held
                .fuel_consumed
                .checked_add(fuel_budget)
                .is_none_or(|total| total > max)
        {
            return Err(exceeded(function, "fuel", max, tenant_id));
        }

        let key = (tenant_id, database_id, function.to_string());
        for entry in [
            usage.by_tenant.entry(tenant_id).or_default(),
            usage.by_function.entry(key).or_default(),
        ] {
            entry.invocations = entry.invocations.saturating_add(1);
            entry.fuel_consumed = entry.fuel_consumed.saturating_add(fuel_budget);
        }
        Ok(QuotaReservation {
            tenant_id,
            database_id,
            function: function.to_string(),
            fuel_budget,
            window: usage.window,
        })
    }

    /// Return the fuel a call did not use.
    pub fn settle(&self, reservation: QuotaReservation, fuel_used: u64) {
        let unused = reservation.fuel_budget.saturating_sub(fuel_used);
        let mut usage = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        if reservation.window != usage.window {
            return;
        }
        if let Some(entry) = usage.by_tenant.get_mut(&reservation.tenant_id) {
            entry.fuel_consumed = entry.fuel_consumed.saturating_sub(unused);
        }
        let key = (
            reservation.tenant_id,
            reservation.database_id,
            reservation.function,
        );
        if let Some(entry) = usage.by_function.get_mut(&key) {
            entry.fuel_consumed = entry.fuel_consumed.saturating_sub(unused);
        }
    }

    /// Usage of one function.
    pub fn get_usage(
        &self,
        tenant_id: TenantId,
        database_id: DatabaseId,
        function: &str,
    ) -> FunctionUsage {
        self.usage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_function
            .get(&(tenant_id, database_id, function.to_string()))
            .copied()
            .unwrap_or_default()
    }

    /// Usage of a tenant across all its functions.
    pub fn get_tenant_usage(&self, tenant_id: TenantId) -> FunctionUsage {
        self.usage
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .by_tenant
            .get(&tenant_id)
            .copied()
            .unwrap_or_default()
    }

    /// Reset all usage counters (for periodic window reset or testing).
    pub fn clear(&self) {
        let mut usage = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        *usage = Usage {
            window: usage.window.wrapping_add(1),
            ..Usage::default()
        };
    }

    fn limits_for(&self, tenant_id: TenantId) -> QuotaLimits {
        self.tenant_limits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&tenant_id)
            .cloned()
            .unwrap_or_else(|| self.default_limits.clone())
    }
}

fn exceeded(function: &str, what: &str, max: u64, tenant_id: TenantId) -> crate::Error {
    crate::Error::ExecutionLimitExceeded {
        detail: format!(
            "WASM UDF '{function}' {what} quota ({max}) exceeded for tenant {}",
            tenant_id.as_u64()
        ),
    }
}

#[cfg(test)]
#[path = "enforcement_tests.rs"]
mod tests;
