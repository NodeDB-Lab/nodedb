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
#[path = "live_select_tests.rs"]
mod tests;
