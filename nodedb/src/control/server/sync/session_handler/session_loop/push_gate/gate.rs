// SPDX-License-Identifier: BUSL-1.1

//! Push-time authorization of the deltas one session receives.
//!
//! The delivery registry routes a delta to a session by its subscriptions
//! alone. Nothing leaves the server until this gate decides it, against the
//! session's principal as it stands at the drain. The gate resolves the
//! principal once per drain and each collection's checks once per drain, so
//! the per-row cost is the row evaluation alone.

use std::collections::HashMap;
use std::sync::Arc;

use crate::control::security::audit::NoopAuditEmitter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthenticatedIdentity, Permission, Role};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::authorization::authorize_collection;
use crate::control::server::sync::session::SyncSession;
use crate::control::state::SharedState;
use crate::event::crdt_sync::subscriptions::SharedSubscriptions;
use crate::event::crdt_sync::types::{DeltaAudience, DeltaOp, OutboundDelta};
use crate::types::DatabaseId;

use super::collection::{CollectionGate, GateInputs};

/// What the session sends for one delta.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in super::super) enum PushDecision {
    /// Send the delta's payload, redacted in place, as an upsert.
    Upsert,
    /// Send a delete for the delta's document: the row left what the session
    /// can see, or the session saw it before it was deleted.
    Delete,
    /// Send nothing.
    Drop,
    /// Send nothing: a redaction rule covers the row and it does not
    /// rewrite.
    DropUnredactable,
}

/// The session's principal and subscriptions, resolved for one drain.
pub(in super::super) struct PushGate {
    identity: AuthenticatedIdentity,
    database_id: DatabaseId,
    auth: AuthContext,
    subscriptions: Arc<SharedSubscriptions>,
    collections: HashMap<String, CollectionGate>,
    /// Read grants on arrays and presence collections, cached per drain.
    grants: HashMap<String, bool>,
}

impl PushGate {
    /// Resolve the gate for one drain of `session`.
    ///
    /// Returns `Ok(None)` when the session has no established identity: there
    /// is no principal to authorize, and the caller delivers nothing. An error
    /// means the principal's request scope did not resolve, or the
    /// principal's address is blacklisted or its account is not active. The
    /// caller delivers nothing and ends the session.
    ///
    /// The scope is resolved against the session's real remote address, as
    /// the shape snapshot's is, so `$auth.*` values an RLS policy names
    /// resolve the same for the push as for the snapshot. The blacklist and
    /// account-status gate is the one subscribe, resync and inbound deltas
    /// pass.
    pub(in super::super) fn for_session(
        shared: &SharedState,
        session: &SyncSession,
    ) -> crate::Result<Option<Self>> {
        let Some(identity) = session.identity.as_ref() else {
            return Ok(None);
        };
        let database_id = session.database_id();
        let scope = RequestAuthScope::builder(identity, shared.auth_stores())
            .with_session_database(Some(database_id))
            .with_session_id(session.session_id.clone())
            .with_optional_verified_jwt(session.verified_jwt())
            .build_for_client(&session.device_metadata.remote_addr)?;
        crate::control::server::session_auth::check_write_admission(shared, &scope)?;
        let auth = scope.scope().auth().clone();
        // An unregistered session holds no subscription, so it is denied
        // every row.
        let subscriptions = shared
            .crdt_sync_delivery
            .subscriptions(&session.session_id)
            .unwrap_or_default();
        Ok(Some(Self {
            identity: identity.clone(),
            database_id,
            auth,
            subscriptions,
            collections: HashMap::new(),
            grants: HashMap::new(),
        }))
    }

    /// Decide what the session sends for `delta`. An [`PushDecision::Upsert`]
    /// leaves the redacted post-image in `delta.payload`.
    pub(in super::super) fn decide(
        &mut self,
        shared: &SharedState,
        delta: &mut OutboundDelta,
    ) -> PushDecision {
        // The registry routes by the registration's scope. The principal's
        // own scope is checked again here, so a delta never crosses a tenant
        // or database boundary even if the two disagree.
        if delta.tenant_id != self.identity.tenant_id.as_u64()
            || delta.database_id != self.database_id
        {
            return PushDecision::Drop;
        }
        match delta.audience {
            DeltaAudience::TenantAdmins => self.decide_admin_notice(delta.op),
            DeltaAudience::Subscribers => {
                if !self.collections.contains_key(&delta.collection) {
                    let inputs = GateInputs {
                        shared,
                        identity: &self.identity,
                        database_id: self.database_id,
                        auth: &self.auth,
                        subscriptions: &self.subscriptions,
                    };
                    let gate = CollectionGate::resolve(&inputs, &delta.collection);
                    self.collections.insert(delta.collection.clone(), gate);
                }
                let Some(gate) = self.collections.get(&delta.collection) else {
                    return PushDecision::Drop;
                };
                let crs = crate::control::crs_context::crs_context_for(shared);
                gate.decide(delta, &shared.redaction, &crs)
            }
        }
    }

    /// Whether the principal holds a read grant on `name`, a collection or an
    /// array, as of this drain. Array frames and shape presence channels pass
    /// this before they leave.
    pub(in super::super) fn read_granted(&mut self, shared: &SharedState, name: &str) -> bool {
        if let Some(granted) = self.grants.get(name) {
            return *granted;
        }
        let granted = authorize_collection(
            &self.identity,
            self.database_id,
            name,
            Permission::Read,
            &shared.permissions,
            &shared.roles,
            &NoopAuditEmitter,
        )
        .is_ok();
        self.grants.insert(name.to_string(), granted);
        granted
    }

    /// Whether the session's registration still holds `collection`: by a
    /// shape, or as a collection its client stores. A purge notice goes out
    /// only while it does.
    pub(in super::super) fn holds(&self, collection: &str) -> bool {
        self.subscriptions.read().holds(collection)
    }

    /// Whether `tenant_id` and `database_id` are the principal's own scope.
    pub(in super::super) fn in_scope(&self, tenant_id: u64, database_id: DatabaseId) -> bool {
        tenant_id == self.identity.tenant_id.as_u64() && database_id == self.database_id
    }

    /// Whether the principal is a superuser or tenant admin: the privilege
    /// the DDL that writes alert, retention and schedule definitions
    /// requires. Those definition notices reach only such a principal.
    pub(in super::super) fn is_tenant_admin(&self) -> bool {
        self.identity.is_superuser || self.identity.has_role(&Role::TenantAdmin)
    }

    /// A definition notice reaches a superuser or tenant admin only.
    fn decide_admin_notice(&self, op: DeltaOp) -> PushDecision {
        if !self.is_tenant_admin() {
            return PushDecision::Drop;
        }
        match op {
            DeltaOp::Upsert => PushDecision::Upsert,
            DeltaOp::Delete => PushDecision::Delete,
        }
    }
}

#[cfg(test)]
#[path = "gate_tests.rs"]
mod tests;
