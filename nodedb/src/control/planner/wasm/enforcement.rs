// SPDX-License-Identifier: BUSL-1.1

//! Per-tenant WASM quota enforcement.
//!
//! Separates the enforcement lifecycle into two steps that bracket execution:
//!
//! 1. [`WasmQuotaEnforcer::check`] — pre-flight before WASM runs. Rejects if the
//!    tenant has hit their invocation count or fuel quota.
//! 2. [`WasmQuotaEnforcer::record`] — post-execution after wasmtime returns. Records
//!    actual fuel consumed and rejects if the cumulative fuel quota is exceeded.
//!
//! Per-invocation fuel limits (hard execution caps) are handled separately by
//! wasmtime's fuel metering in [`super::fuel`]. This enforcer tracks accumulated
//! usage across invocations for tenant-level quota enforcement.

use std::collections::HashMap;
use std::sync::Mutex;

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

/// Per-function usage counters.
#[derive(Debug, Clone, Default)]
pub struct FunctionUsage {
    /// Total committed invocations.
    pub invocations: u64,
    /// Total fuel consumed across all committed invocations.
    pub fuel_consumed: u64,
}

/// Per-tenant WASM quota enforcer.
///
/// Thread-safe. Shared across all DataFusion UDF invocations on the Control Plane.
pub struct WasmQuotaEnforcer {
    /// (tenant_id, function_name) → accumulated usage.
    usage: Mutex<HashMap<(u64, String), FunctionUsage>>,
    /// Default limits when no per-tenant override is set.
    default_limits: QuotaLimits,
    /// Per-tenant limit overrides (set via admin DDL or config).
    tenant_limits: Mutex<HashMap<u64, QuotaLimits>>,
}

impl WasmQuotaEnforcer {
    pub fn new(default_limits: QuotaLimits) -> Self {
        Self {
            usage: Mutex::new(HashMap::new()),
            default_limits,
            tenant_limits: Mutex::new(HashMap::new()),
        }
    }

    /// Override the quota limits for a specific tenant.
    pub fn set_tenant_limits(&self, tenant_id: u64, limits: QuotaLimits) {
        self.tenant_limits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(tenant_id, limits);
    }

    /// Pre-flight check — call this **before** executing WASM.
    ///
    /// Rejects if the tenant has reached their maximum invocation count or
    /// fuel quota. Does not modify any counters.
    pub fn check(&self, tenant_id: u64, function_name: &str) -> crate::Result<()> {
        let limits = self.limits_for(tenant_id);
        if limits.max_invocations.is_none() && limits.max_fuel.is_none() {
            return Ok(());
        }

        let map = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        let current = map
            .get(&(tenant_id, function_name.to_string()))
            .cloned()
            .unwrap_or_default();

        if let Some(max_inv) = limits.max_invocations
            && current.invocations >= max_inv
        {
            return Err(crate::Error::ExecutionLimitExceeded {
                detail: format!(
                    "WASM UDF '{function_name}' invocation quota ({max_inv}) exceeded for tenant {tenant_id}"
                ),
            });
        }
        if let Some(max_fuel) = limits.max_fuel
            && current.fuel_consumed >= max_fuel
        {
            return Err(crate::Error::ExecutionLimitExceeded {
                detail: format!(
                    "WASM UDF '{function_name}' fuel quota ({max_fuel}) exceeded for tenant {tenant_id}"
                ),
            });
        }
        Ok(())
    }

    /// Post-execution recording — call this **after** WASM returns successfully.
    ///
    /// Records the invocation and fuel consumed. Rejects if the cumulative fuel
    /// quota is exceeded, returning an error that the caller should surface to
    /// the client (the invocation already happened and its usage is recorded).
    pub fn record(
        &self,
        tenant_id: u64,
        function_name: &str,
        fuel_consumed: u64,
    ) -> crate::Result<()> {
        let limits = self.limits_for(tenant_id);

        let mut map = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        let entry = map
            .entry((tenant_id, function_name.to_string()))
            .or_default();

        entry.invocations = entry.invocations.saturating_add(1);
        entry.fuel_consumed = entry.fuel_consumed.saturating_add(fuel_consumed);

        if let Some(max_fuel) = limits.max_fuel
            && entry.fuel_consumed > max_fuel
        {
            return Err(crate::Error::ExecutionLimitExceeded {
                detail: format!(
                    "WASM UDF '{function_name}' fuel quota ({max_fuel}) exceeded for tenant {tenant_id}"
                ),
            });
        }
        Ok(())
    }

    /// Get usage for a specific (tenant, function) pair.
    pub fn get_usage(&self, tenant_id: u64, function_name: &str) -> FunctionUsage {
        let map = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        map.get(&(tenant_id, function_name.to_string()))
            .cloned()
            .unwrap_or_default()
    }

    /// Get all usage entries for a tenant.
    pub fn get_tenant_usage(&self, tenant_id: u64) -> Vec<(String, FunctionUsage)> {
        let map = self.usage.lock().unwrap_or_else(|p| p.into_inner());
        map.iter()
            .filter(|((tid, _), _)| *tid == tenant_id)
            .map(|((_, name), usage)| (name.clone(), usage.clone()))
            .collect()
    }

    /// Reset all usage counters (for periodic window reset or testing).
    pub fn clear(&self) {
        self.usage.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    fn limits_for(&self, tenant_id: u64) -> QuotaLimits {
        self.tenant_limits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(&tenant_id)
            .cloned()
            .unwrap_or_else(|| self.default_limits.clone())
    }
}

impl Default for WasmQuotaEnforcer {
    fn default() -> Self {
        Self::new(QuotaLimits::default())
    }
}

#[cfg(test)]
#[path = "enforcement_tests.rs"]
mod tests;
