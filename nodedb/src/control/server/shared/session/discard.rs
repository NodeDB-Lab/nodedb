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
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering::Relaxed;

    use pgwire::api::stmt::StoredStatement;
    use pgwire::api::store::Entry;

    use crate::bridge::dispatch::Dispatcher;
    use crate::control::planner::descriptor_set::DescriptorVersionSet;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::sessions::{SessionBindRequest, bind_session};
    use crate::control::server::admission::ScopedConnectionPermit;
    use crate::control::server::pgwire::handler::prepared::ParsedStatement;
    use crate::control::server::response_shape::schema::OutputSchema;
    use crate::control::server::response_shape::types::ShapedRows;
    use crate::control::server::session_auth::trust_identity;
    use crate::control::server::shared::session::{
        ConnectionId, ConnectionMetadata, SessionId, TempTableEntry, temp_tables::OnCommitAction,
    };
    use crate::control::state::SharedState;
    use crate::types::DatabaseId;
    use crate::wal::WalManager;

    use super::*;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("t.wal")).expect("wal"));
        let (dispatcher, _) = Dispatcher::new(1, 64);
        (SharedState::new(dispatcher, wal).expect("state"), dir)
    }

    #[test]
    fn reset_session_preserves_connection_bindings_and_resets_mutable_state() {
        let (state, _dir) = test_state();
        let test_secret = format!("test-secret-{}", std::process::id());
        state
            .credentials
            .create_user(
                "alice",
                &test_secret,
                TenantId::new(1),
                vec![Role::Superuser],
            )
            .expect("create user");
        let mut ident = trust_identity(&state, "alice").expect("identity");
        ident.auth_method = AuthMethod::ScramSha256;

        let store = SessionStore::new();
        let conn_id = ConnectionId::new(7).expect("conn id");
        let meta = ConnectionMetadata {
            peer_addr: "127.0.0.1:4100".parse().expect("peer"),
            local_addr: "127.0.0.1:5432".parse().expect("local"),
        };
        store.register_connection(conn_id, meta).expect("register");
        let session_id = SessionId::from(conn_id);

        let db_id = DatabaseId::new(42);
        store.set_current_database(session_id, db_id);
        let permit =
            ScopedConnectionPermit::acquire(&state.admission_registry, db_id, TenantId::new(1))
                .expect("permit");
        assert!(store.set_admission_permit(session_id, permit));

        let binding = Arc::new(
            bind_session(
                &state,
                SessionBindRequest::new(&ident, "pgwire", "127.0.0.1:4100").in_database(db_id),
            )
            .expect("bind"),
        );
        let bound_id = binding.session_id().to_owned();
        assert!(store.set_binding(session_id, binding));
        store.set_base_tenant_id(session_id, TenantId::new(1));
        store.set_identity(
            session_id,
            AuthenticatedIdentity::new_regular(
                ident.user_id,
                "alice",
                TenantId::new(99),
                AuthMethod::ScramSha256,
                vec![Role::Superuser],
                Some(db_id),
                DatabaseSet::All,
            ),
        );
        store.set_effective_tenant_id(session_id, Some(TenantId::new(99)));
        store.set_parameter(session_id, "application_name".into(), "bench".into());
        store
            .put_named_prepared(
                session_id,
                "p1".into(),
                Entry::Value(Arc::new(StoredStatement::new(
                    "p1".into(),
                    ParsedStatement::simple(
                        "SELECT 1".into(),
                        Vec::new(),
                        Vec::new(),
                        Vec::new(),
                        false,
                    ),
                    Vec::new(),
                ))),
            )
            .expect("prepare");
        store.put_unnamed_prepared(
            session_id,
            Entry::Value(Arc::new(StoredStatement::new(
                pgwire::api::DEFAULT_NAME.into(),
                ParsedStatement::simple(
                    "SELECT 2".into(),
                    Vec::new(),
                    Vec::new(),
                    Vec::new(),
                    false,
                ),
                Vec::new(),
            ))),
        );
        store.put_cached_plan(
            session_id,
            "SELECT 1",
            Vec::new(),
            DescriptorVersionSet::new(),
            OutputSchema::default(),
        );
        store.declare_cursor(
            session_id,
            "c1".into(),
            ShapedRows::text_rows(vec!["x".into()], Vec::new()),
            false,
            true,
        );
        store.register_temp_table(
            session_id,
            "tmp_t".into(),
            TempTableEntry {
                schema: Arc::new(arrow::datatypes::Schema::empty()),
                on_commit: OnCommitAction::PreserveRows,
                batches: Vec::new(),
            },
        );
        if let Some(seq_vals) = store.sequence_values(session_id) {
            seq_vals.record(db_id.as_u64(), 1, "s", 11);
        }
        store.push_notice(session_id, "stale notice".into());
        store.begin_request(session_id);

        store.reset_session(session_id);

        assert_eq!(store.get_current_database(session_id), Some(db_id));
        assert_eq!(
            store.binding(session_id).as_ref().map(|b| b.session_id()),
            Some(bound_id.as_str())
        );
        assert_eq!(state.session_registry.count(None), 1);
        assert_eq!(store.get_effective_tenant_id(session_id), None);
        assert_eq!(
            store.identity(session_id).map(|i| i.tenant_id),
            Some(TenantId::new(1))
        );
        assert_eq!(
            store
                .get_parameter(session_id, "application_name")
                .as_deref(),
            Some("")
        );
        assert!(store.get_prepared(session_id, "p1").is_none());
        assert!(store.get_prepared(session_id, "").is_none());
        assert!(store.temp_table_names(session_id).is_empty());
        assert!(store.fetch_cursor(session_id, "c1", 1).is_err());
        assert!(store.drain_notices(session_id).is_empty());
        assert_eq!(
            store
                .sequence_values(session_id)
                .and_then(|s| s.last(db_id.as_u64(), 1, "s")),
            None
        );
        store.read_session(session_id, |s| {
            assert!(s.admission_permit.is_some());
            assert_eq!(s.in_flight.load(Relaxed), 1);
        });
        assert!(store.take_pending_portal_clear(session_id));
        assert!(!store.take_pending_portal_clear(session_id));
        store.end_request(session_id);
    }

    #[test]
    fn targeted_discards_clear_only_their_target() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:4101".parse().expect("addr");
        store.ensure_session(addr);
        let session_id = SessionId::from(addr);

        store.put_cached_plan(
            session_id,
            "SELECT 1",
            Vec::new(),
            DescriptorVersionSet::new(),
            OutputSchema::default(),
        );
        store.register_temp_table(
            session_id,
            "tmp_t".into(),
            TempTableEntry {
                schema: Arc::new(arrow::datatypes::Schema::empty()),
                on_commit: OnCommitAction::PreserveRows,
                batches: Vec::new(),
            },
        );
        if let Some(seq_vals) = store.sequence_values(session_id) {
            seq_vals.record(1, 1, "seq_a", 7);
        }

        store.clear_plan_cache(session_id);
        assert!(!store.temp_table_names(session_id).is_empty());
        assert_eq!(
            store
                .sequence_values(session_id)
                .and_then(|s| s.last(1, 1, "seq_a")),
            Some(7)
        );

        store.clear_sequence_values(session_id);
        assert_eq!(
            store
                .sequence_values(session_id)
                .and_then(|s| s.last(1, 1, "seq_a")),
            None
        );
        assert!(!store.temp_table_names(session_id).is_empty());

        store.clear_temp_tables(session_id);
        assert!(store.temp_table_names(session_id).is_empty());
    }
}
