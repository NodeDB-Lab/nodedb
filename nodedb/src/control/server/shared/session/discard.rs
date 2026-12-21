// SPDX-License-Identifier: BUSL-1.1

//! `DISCARD` session reset and targeted state-clearing helpers on [`SessionStore`].
//!
//! Connection-scoped state (`current_database`, `binding`, `admission_permit`,
//! `base_tenant_id`, `in_flight`, `last_activity_ms`) survives `reset_session`.
//! Mutable session state (parameters, `effective_tenant_id`, unified prepared
//! statements, portals pending flag, plan cache, cursors, temporary tables,
//! `currval` history, live subscriptions, notices) resets cleanly.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::types::TenantId;

use super::connection::SessionId;
use super::state::default_parameters;
use super::store::SessionStore;

impl SessionStore {
    /// Record the authenticated login's base tenant so `DISCARD ALL` can
    /// restore it after clearing any `SET TENANT` override.
    pub fn set_base_tenant_id(&self, id: impl Into<SessionId>, tenant_id: TenantId) {
        self.write_session(id, |session| {
            session.base_tenant_id = Some(tenant_id);
        });
    }

    /// Resolve the identity effective right now for `id`, reflecting any
    /// mid-batch `SET TENANT` or `DISCARD ALL`.
    pub fn effective_identity(
        &self,
        id: impl Into<SessionId>,
        fallback: &AuthenticatedIdentity,
    ) -> AuthenticatedIdentity {
        self.read_session(id, |session| {
            let mut resolved = fallback.clone();
            if let Some(base_tenant_id) = session.base_tenant_id {
                resolved.tenant_id = base_tenant_id;
            }
            if resolved.is_superuser
                && let Some(effective) = session.effective_tenant_id
            {
                resolved.tenant_id = effective;
            }
            resolved
        })
        .unwrap_or_else(|| fallback.clone())
    }

    /// Reset all mutable session state in place while preserving connection
    /// identity, database binding, session-registry binding, admission permit,
    /// and activity tracking.
    ///
    /// Callers with access to `SharedState` must invoke
    /// [`SessionStore::unlisten_all_channels`] first so `NotifyBus` unregisters
    /// active listeners cleanly.
    pub fn reset_session(&self, id: impl Into<SessionId>) {
        self.write_session(id, |session| {
            session.effective_tenant_id = None;
            if let Some(base_tenant_id) = session.base_tenant_id
                && let Some(ref mut identity) = session.identity
            {
                identity.tenant_id = base_tenant_id;
            }
            session.parameters = default_parameters();
            session.cursors.clear();
            session.live_subscriptions.clear();
            session.listen_handles.clear();
            session.pending_notices.clear();
            session.prepared_stmts.clear();
            session.temp_tables.clear();
            session.plan_cache.clear();
            session.sequence_values.clear();
            session.pending_wire_portal_clear = true;
        });
    }

    /// Clear cached statement plans for this session (`DISCARD PLANS`).
    pub fn clear_plan_cache(&self, id: impl Into<SessionId>) {
        self.write_session(id, |session| {
            session.plan_cache.clear();
        });
    }

    /// Clear recorded `currval` sequence values for this session (`DISCARD SEQUENCES`).
    pub fn clear_sequence_values(&self, id: impl Into<SessionId>) {
        self.write_session(id, |session| {
            session.sequence_values.clear();
        });
    }

    /// Drop all session-local temporary tables (`DISCARD TEMP`).
    pub fn clear_temp_tables(&self, id: impl Into<SessionId>) {
        self.write_session(id, |session| {
            session.temp_tables.clear();
        });
    }

    /// Consume the pending portal-clear flag set by `DISCARD ALL`,
    /// `USE DATABASE`, or `SET TENANT` so the pgwire handler clears portals
    /// from `PortalStore`.
    pub fn take_pending_portal_clear(&self, id: impl Into<SessionId>) -> bool {
        self.write_session(id, |session| {
            if !session.pending_wire_portal_clear {
                return false;
            }
            session.pending_wire_portal_clear = false;
            true
        })
        .unwrap_or(false)
    }
}

#[cfg(test)]
#[path = "discard_tests.rs"]
mod tests;
