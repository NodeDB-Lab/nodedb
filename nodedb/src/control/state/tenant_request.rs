// SPDX-License-Identifier: BUSL-1.1

//! Cancellation-safe tenant request quota accounting.

use crate::types::TenantId;

use super::SharedState;

/// Records one in-flight tenant request until it is dropped.
///
/// Construct this immediately after quota admission and retain it for the
/// complete dispatch interval. Rust drop semantics balance accounting during
/// normal completion, early returns, panic unwinding, and future cancellation.
pub struct TenantRequestGuard<'a> {
    state: &'a SharedState,
    tenant_id: TenantId,
}

impl<'a> TenantRequestGuard<'a> {
    pub(super) fn start(state: &'a SharedState, tenant_id: TenantId) -> Self {
        state.tenant_request_start(tenant_id);
        Self { state, tenant_id }
    }
}

impl Drop for TenantRequestGuard<'_> {
    fn drop(&mut self) {
        self.state.tenant_request_end(self.tenant_id);
    }
}

impl SharedState {
    /// Start cancellation-safe in-flight request accounting for `tenant_id`.
    pub fn tenant_request_guard(&self, tenant_id: TenantId) -> TenantRequestGuard<'_> {
        TenantRequestGuard::start(self, tenant_id)
    }
}

#[cfg(test)]
#[path = "tenant_request_tests.rs"]
mod tests;
