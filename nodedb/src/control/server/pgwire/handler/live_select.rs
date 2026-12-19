// SPDX-License-Identifier: BUSL-1.1

//! `LIVE SELECT` — create and gate change-stream subscriptions bound to the
//! current pgwire session.

use std::sync::Arc;

use pgwire::api::results::{DataRowEncoder, QueryResponse, Response};
use pgwire::error::PgWireResult;

use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::ddl_encode::ddl_results_to_pgwire;
use crate::control::server::pgwire::types::wire_type::TEXT_RESULTS;
use crate::control::server::shared::ddl::neutral::change_read_gate::{
    current_delivery_identity, gate_change_collection_allowing_rls, gate_change_wildcard,
};
use crate::control::server::shared::ddl::neutral::live_select::{
    live_event_passes_rls, subscribe_live_select_with_rls_filter,
};
use crate::control::server::shared::session::SessionId;

use super::super::types::text_field;
use super::core::NodeDbPgHandler;

impl NodeDbPgHandler {
    /// Handle `LIVE SELECT`: parse via `nodedb-sql`, gate against RBAC / RLS /
    /// permission trees / redacted primary keys, subscribe to the collection's
    /// change stream, and return a single-row description.
    pub(super) async fn handle_live_select(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
        sql: &str,
    ) -> PgWireResult<Vec<Response>> {
        let database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);

        let live =
            match subscribe_live_select_with_rls_filter(&self.state, identity, database_id, sql)
                .await
            {
                Ok(live) => live,
                Err(err) => return ddl_results_to_pgwire(Err(err), &TEXT_RESULTS),
            };

        let sub_id = live.subscription_id;
        let channel = live.channel;
        let coll_name = live.collection;
        self.sessions
            .add_live_subscription(session_id, channel.clone(), live.subscription);

        tracing::info!(
            sub_id,
            collection = coll_name,
            channel,
            "LIVE SELECT subscription created"
        );

        use futures::stream;
        let schema = Arc::new(vec![
            text_field("subscription_id"),
            text_field("channel"),
            text_field("collection"),
            text_field("status"),
        ]);
        let mut encoder = DataRowEncoder::new(schema.clone());
        let _ = encoder.encode_field(&sub_id.to_string());
        let _ = encoder.encode_field(&channel);
        let _ = encoder.encode_field(&coll_name);
        let _ = encoder.encode_field(&"active");
        let row = encoder.take_row();
        Ok(vec![Response::Query(QueryResponse::new(
            schema,
            stream::iter(vec![Ok(row)]),
        ))])
    }

    /// Re-check authorization, identity validity, policies, permission trees,
    /// and primary-key redaction before draining pending LIVE notifications.
    ///
    /// Disallowed subscriptions are dropped from `SessionStore` before draining
    /// so buffered events are never delivered after a revocation or policy
    /// change. Never holds `SessionStore` or `permission_cache` locks across
    /// `.await`.
    pub(super) async fn drain_authorized_live_notifications(
        &self,
        identity: &AuthenticatedIdentity,
        session_id: SessionId,
    ) -> (Vec<(String, String)>, Vec<String>) {
        let targets = self.sessions.live_subscription_targets(session_id);
        if targets.is_empty() {
            return (Vec::new(), Vec::new());
        }

        let Some(current_identity) = current_delivery_identity(&self.state, identity) else {
            let halted_channels = self
                .sessions
                .remove_live_subscriptions_for(session_id, &targets);
            return (Vec::new(), halted_channels);
        };

        let mut disallowed = Vec::new();
        for (database_id, collection) in targets {
            let allowed = if collection.is_empty() {
                gate_change_wildcard(&self.state, &current_identity, database_id, "LIVE SELECT")
                    .await
            } else {
                gate_change_collection_allowing_rls(
                    &self.state,
                    &current_identity,
                    database_id,
                    &collection,
                    "LIVE SELECT",
                )
                .await
            };
            if allowed.is_err() {
                disallowed.push((database_id, collection));
            }
        }

        let halted_channels = if disallowed.is_empty() {
            Vec::new()
        } else {
            self.sessions
                .remove_live_subscriptions_for(session_id, &disallowed)
        };
        let session_label = match session_id {
            SessionId::Connection(connection_id) => connection_id.to_string(),
            SessionId::LegacySocket(peer_addr) => peer_addr.to_string(),
        };
        let mut auth = AuthContext::from_identity(&current_identity, session_label);
        let crs =
            crate::control::crs_context::catalog_crs_context(self.state.credentials.catalog());
        let notifications = self.sessions.drain_live_notifications_filtered(
            session_id,
            |database_id, collection, event| {
                if collection.is_empty() {
                    return true;
                }
                auth.database_id = Some(database_id);
                live_event_passes_rls(&self.state.rls, &auth, collection, event, &crs)
            },
        );
        (notifications, halted_channels)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::config::auth::AuthMode;
    use crate::control::change_stream::{ChangeEvent, ChangeOperation};
    use crate::control::security::apikey::CreateKeyParams;
    use crate::control::security::blacklist::store::user_entry_id;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::security::predicate::{
        CompareOp, PolicyMode, PredicateValue, RlsPredicate,
    };
    use crate::control::security::rls::{PolicyType, RlsPolicy};
    use crate::control::state::SharedState;
    use crate::types::{DatabaseId, Lsn, TenantId};
    use crate::wal::WalManager;
    use nodedb_types::RowIdentity;

    fn test_handler_with_user() -> (tempfile::TempDir, NodeDbPgHandler, AuthenticatedIdentity) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        let tenant = TenantId::new(1);
        let user_id = state
            .credentials
            .create_service_account(
                "live-rls-user",
                tenant,
                vec![Role::ReadOnly],
                vec![DatabaseId::DEFAULT],
            )
            .expect("create service account");
        let token = state
            .api_keys
            .create_key(
                CreateKeyParams {
                    username: "live-rls-user",
                    user_id,
                    tenant_id: tenant,
                    expires_secs: 0,
                    scope: vec![],
                    accessible_databases: vec![DatabaseId::DEFAULT],
                },
                Some(state.credentials.catalog()),
            )
            .expect("create api key");
        let key_record = state.api_keys.verify_key(&token).expect("api key record");
        let identity = state.api_keys.to_identity(
            &key_record,
            vec![Role::ReadOnly],
            false,
            DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
        );
        (dir, NodeDbPgHandler::new(state, AuthMode::Trust), identity)
    }

    fn install_owner_rls_policy(handler: &NodeDbPgHandler, tenant_id: u64, auth_field: &str) {
        handler
            .state
            .rls
            .create_policy(RlsPolicy {
                name: "own_orders".into(),
                collection: "orders".into(),
                display_collection: "orders".into(),
                tenant_id,
                policy_type: PolicyType::Read,
                mode: PolicyMode::Permissive,
                on_deny: Default::default(),
                compiled_predicate: Some(RlsPredicate::Compare {
                    field: "owner_id".into(),
                    op: CompareOp::Eq,
                    value: PredicateValue::AuthRef(auth_field.into()),
                }),
                enabled: true,
                created_by: "admin".into(),
                created_at: 0,
            })
            .expect("create RLS policy");
    }

    fn publish_order(
        handler: &NodeDbPgHandler,
        lsn: u64,
        doc_id: &str,
        after: Option<serde_json::Value>,
    ) {
        handler.state.change_stream.settle_entry(
            lsn,
            lsn,
            DatabaseId::DEFAULT,
            vec![ChangeEvent {
                lsn: Lsn::new(lsn),
                tenant_id: TenantId::new(1),
                collection: "orders".into(),
                document_id: RowIdentity::from_user_key(doc_id),
                operation: ChangeOperation::Insert,
                timestamp_ms: lsn,
                after,
            }],
        );
    }

    #[tokio::test]
    async fn live_select_admits_rls_and_filters_frames_with_auth_sub() {
        let (_dir, handler, identity) = test_handler_with_user();
        let owner_id = identity.user_id.to_string();
        install_owner_rls_policy(&handler, identity.tenant_id.as_u64(), "sub");

        let addr: std::net::SocketAddr = "127.0.0.1:5101".parse().expect("parse addr");
        let session_id = SessionId::LegacySocket(addr);
        handler.sessions.ensure_session(addr);

        let responses = handler
            .handle_live_select(&identity, session_id, "LIVE SELECT * FROM orders")
            .await
            .expect("RLS-protected LIVE SELECT must be admitted");
        assert!(
            matches!(responses.as_slice(), [Response::Query(_)]),
            "expected Query response for active subscription"
        );
        assert!(handler.sessions.has_live_subscriptions(session_id));

        publish_order(
            &handler,
            1,
            "o_mine",
            Some(serde_json::json!({ "owner_id": owner_id })),
        );
        publish_order(
            &handler,
            2,
            "o_other",
            Some(serde_json::json!({ "owner_id": "999999" })),
        );
        publish_order(&handler, 3, "o_empty", None);

        let (notifications, halted) = handler
            .drain_authorized_live_notifications(&identity, session_id)
            .await;
        assert!(halted.is_empty(), "active identity must not halt feed");
        assert_eq!(notifications.len(), 1, "only matching row should deliver");
        assert_eq!(notifications[0].0, "live_orders");
        assert!(
            notifications[0].1.starts_with("INSERT:o_mine;cursor="),
            "unexpected payload: {}",
            notifications[0].1
        );
    }

    #[tokio::test]
    async fn live_select_halts_and_drops_buffered_events_on_revocation() {
        let (_dir, handler, identity) = test_handler_with_user();
        let owner_id = identity.user_id.to_string();
        install_owner_rls_policy(&handler, identity.tenant_id.as_u64(), "id");

        let addr: std::net::SocketAddr = "127.0.0.1:5102".parse().expect("parse addr");
        let session_id = SessionId::LegacySocket(addr);
        handler.sessions.ensure_session(addr);

        let responses = handler
            .handle_live_select(&identity, session_id, "LIVE SELECT * FROM orders")
            .await
            .expect("RLS-protected LIVE SELECT must be admitted");
        assert!(matches!(responses.as_slice(), [Response::Query(_)]));

        publish_order(
            &handler,
            1,
            "o_secret",
            Some(serde_json::json!({ "owner_id": owner_id })),
        );

        let entry_id = user_entry_id(identity.user_id, &identity.username);
        handler
            .state
            .blacklist
            .blacklist_user(&entry_id, "revoked", "admin", 0)
            .expect("blacklist user");

        let (notifications, halted) = handler
            .drain_authorized_live_notifications(&identity, session_id)
            .await;
        assert!(
            notifications.is_empty(),
            "revoked identity must not receive buffered events"
        );
        assert_eq!(halted, vec!["live_orders".to_string()]);
        assert!(!handler.sessions.has_live_subscriptions(session_id));
    }
}
