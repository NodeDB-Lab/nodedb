// SPDX-License-Identifier: BUSL-1.1

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use futures::SinkExt;
use futures::future::{Either, select};
use futures::sink::Sink;
use pgwire::api::copy::{send_copy_both_response, send_copy_in_response, send_copy_out_response};
use pgwire::api::query::{
    SimpleQueryHandler, send_execution_response, send_query_response, send_ready_for_query,
};
use pgwire::api::results::Response;
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, ConnectionHandle, PgWireConnectionState};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::response::EmptyQueryResponse;
use pgwire::messages::simplequery::Query;

use super::NodeDbPgHandler;
use crate::control::server::pgwire::handler::in_flight::InFlightGuard;
use crate::control::server::pgwire::types::wire_type::TEXT_RESULTS;
use crate::control::server::shared::session::TransactionState;
use nodedb_sql::txn_control::{TxnControl, classify as classify_txn_control};

impl NodeDbPgHandler {
    async fn run_simple_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<bool>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        if !matches!(client.state(), PgWireConnectionState::ReadyForQuery) {
            return Err(PgWireError::NotReadyForQuery);
        }

        client.set_state(PgWireConnectionState::QueryInProgress);
        let query_string = query.query;

        if query_string.chars().all(|c| c == ';' || c.is_whitespace()) {
            client
                .feed(PgWireBackendMessage::EmptyQueryResponse(
                    EmptyQueryResponse::new(),
                ))
                .await?;
            return Ok(false);
        }

        let cancel_rx = match client.session_extensions().get::<Arc<ConnectionHandle>>() {
            Some(handle) => Some(handle.start_query().await),
            None => None,
        };
        let resp = if let Some(cancel_rx) = cancel_rx {
            match select(self.do_query(client, &query_string), cancel_rx).await {
                Either::Left((result, _)) => result,
                Either::Right(_) => Err(PgWireError::QueryCanceled),
            }
        } else {
            self.do_query(client, &query_string).await
        }?;

        for r in resp {
            match r {
                Response::EmptyQuery => {
                    client
                        .feed(PgWireBackendMessage::EmptyQueryResponse(
                            EmptyQueryResponse::new(),
                        ))
                        .await?;
                }
                Response::Query(results) => {
                    send_query_response(client, results, true).await?;
                }
                Response::Execution(tag)
                | Response::TransactionStart(tag)
                | Response::TransactionEnd(tag) => {
                    send_execution_response(client, tag).await?;
                }
                Response::Error(e) => {
                    client
                        .feed(PgWireBackendMessage::ErrorResponse((*e).into()))
                        .await?;
                }
                Response::CopyIn(result) => {
                    send_copy_in_response(client, result).await?;
                    client.set_state(PgWireConnectionState::CopyInProgress(false));
                }
                Response::CopyOut(result) => {
                    send_copy_out_response(client, result).await?;
                }
                Response::CopyBoth(result) => {
                    send_copy_both_response(client, result).await?;
                    client.set_state(PgWireConnectionState::CopyInProgress(false));
                }
            }
        }

        Ok(matches!(
            client.state(),
            PgWireConnectionState::CopyInProgress(_)
        ))
    }
}

// ── SimpleQueryHandler ──────────────────────────────────────────────

#[async_trait]
impl SimpleQueryHandler for NodeDbPgHandler {
    async fn on_query<C>(&self, client: &mut C, query: Query) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let outcome = self.run_simple_query(client, query).await;
        self.apply_pending_wire_portal_clear(client);
        if outcome.is_err() {
            self.sessions.fail_transaction(self.session_id);
        }
        self.sync_client_txn_status(client);
        let is_copy_in = outcome?;
        if !is_copy_in {
            client.set_state(PgWireConnectionState::ReadyForQuery);
            send_ready_for_query(client, client.transaction_status()).await?;
        }
        Ok(())
    }

    async fn do_query<C>(&self, client: &mut C, query: &str) -> PgWireResult<Vec<Response>>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session_id = self.session_id;

        // Keep this statement ineligible for idle teardown until every exit
        // path completes and the guard stamps the session's last activity.
        let _in_flight = InFlightGuard::new(&self.sessions, session_id, "simple_query");

        // Pin a deadline for the message's own work before any statement
        // runs. `execute_statements` pins a fresh one for each statement the message
        // splits into, so one statement's time never counts against the
        // next. The guard restores the previous value on every exit path.
        let _statement_scope = self.enter_statement_deadline(session_id);
        let _read_scope =
            crate::control::server::shared::session::read_scope::enter(&self.sessions, session_id);

        let identity = self.resolve_identity(client, &session_id)?;
        self.authorize_session_database(&identity, session_id)?;

        // Emit db.id / db.name trace fields at session bind so that any
        // downstream spans inherit the database context.
        let current_db = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        let db_name: String = self
            .state
            .credentials
            .catalog()
            .get_database(current_db)
            .ok()
            .flatten()
            .map(|d| d.name.clone())
            .unwrap_or_else(|| "default".to_string());
        tracing::debug!(
            db.id = current_db.as_u64(),
            db.name = %db_name,
            user = %identity.username,
            "session query dispatch",
        );

        // Warn on BEGIN inside a block and on COMMIT outside one, as
        // PostgreSQL does.
        let control = classify_txn_control(query);
        if matches!(control, Some(TxnControl::Begin(_)))
            && self.sessions.transaction_state(session_id) == TransactionState::InBlock
        {
            let notice = super::super::super::types::notice_warning(
                "there is already a transaction in progress",
            );
            let _ = client
                .send(PgWireBackendMessage::NoticeResponse(notice))
                .await;
        }

        if control == Some(TxnControl::Commit)
            && self.sessions.transaction_state(session_id) == TransactionState::Idle
        {
            let notice =
                super::super::super::types::notice_warning("there is no transaction in progress");
            let _ = client
                .send(PgWireBackendMessage::NoticeResponse(notice))
                .await;
        }

        // `execute_simple_query` installs the DDL audit context of each
        // statement the message splits into. An error after earlier
        // statements answers their responses, then the ErrorResponse.
        let result = self
            .execute_simple_query(&identity, session_id, query, &TEXT_RESULTS)
            .await;

        // Drain queued NOTICE messages emitted by response shapers (e.g.
        // `truncated_before_horizon` on array slices) and raised below them
        // (`session::statement_notice`), and send them before
        // the query result so the client associates the warning with the
        // current statement.
        for message in self
            .sessions
            .drain_notices(session_id)
            .into_iter()
            .chain(crate::control::server::shared::session::statement_notice::take())
        {
            let notice = super::super::super::types::notice_warning(&message);
            let _ = client
                .send(PgWireBackendMessage::NoticeResponse(notice))
                .await;
        }
        // Cross-shard reads the query made join the transaction's
        // read-set.
        crate::control::server::shared::session::pending_shard_reads::record_pending(
            &self.sessions,
            session_id,
        );

        // Re-check identity/policy/redaction gates and drain pending LIVE SELECT
        // notifications as pgwire async NotificationResponse messages.
        if self.sessions.has_live_subscriptions(session_id) {
            let (notifications, halted_channels) = self
                .drain_authorized_live_notifications(&identity, session_id)
                .await;
            for channel in halted_channels {
                let notice = super::super::super::types::notice_warning(&format!(
                    "LIVE SELECT subscription on channel '{channel}' halted: authorization or policy changed"
                ));
                let _ = client
                    .send(PgWireBackendMessage::NoticeResponse(notice))
                    .await;
            }
            for (channel, payload) in notifications {
                let notification = pgwire::messages::response::NotificationResponse::new(
                    0, // backend PID (not meaningful for NodeDB)
                    channel, payload,
                );
                let _ = client
                    .send(PgWireBackendMessage::NotificationResponse(notification))
                    .await;
            }
        }

        // Drain pending LISTEN/NOTIFY notifications and deliver as pgwire
        // NotificationResponse messages (between queries, per PG semantics).
        if self.sessions.has_listen_subscriptions(session_id) {
            let notifications = self.sessions.drain_listen_notifications(session_id);
            for n in notifications {
                let notification = pgwire::messages::response::NotificationResponse::new(
                    n.pid, n.channel, n.payload,
                );
                let _ = client
                    .send(PgWireBackendMessage::NotificationResponse(notification))
                    .await;
            }
        }

        result
    }
}
