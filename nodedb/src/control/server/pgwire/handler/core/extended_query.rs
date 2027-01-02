// SPDX-License-Identifier: BUSL-1.1

//! Extended-query protocol handler implementation for [`NodeDbPgHandler`].
//!
//! All prepared statements (`Parse`, `Bind`, `Describe('S')`, `Close('S')`) share
//! the unified per-session namespace in [`SessionStore`] with SQL-level
//! `PREPARE` / `EXECUTE` / `DEALLOCATE`.

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use futures::SinkExt;
use futures::sink::Sink;
use nodedb_sql::txn_control::classify as classify_txn_control;
use pgwire::api::portal::Portal;
use pgwire::api::query::{ExtendedQueryHandler, send_describe_response};
use pgwire::api::results::{
    DescribePortalResponse, DescribeResponse, DescribeStatementResponse, Response,
};
use pgwire::api::stmt::StoredStatement;
use pgwire::api::store::{Entry, PortalStore};
use pgwire::api::{ClientInfo, ClientPortalStore, DEFAULT_NAME};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::extendedquery::{
    Bind, BindComplete, Close, CloseComplete, Describe, Execute, Parse, ParseComplete,
    Sync as PgSync, TARGET_TYPE_BYTE_PORTAL, TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::ReadyForQuery;

use crate::control::server::pgwire::types::{error_to_pg, notice_warning, sqlstate_error};
use crate::control::server::shared::session::TransactionState;

use super::super::in_flight::InFlightGuard;
use super::super::prepared::parse_refusal::reject_multi_statement;
use super::super::prepared::{NodeDbQueryParser, ParsedStatement};
use super::NodeDbPgHandler;

#[async_trait]
impl ExtendedQueryHandler for NodeDbPgHandler {
    type Statement = ParsedStatement;
    type QueryParser = NodeDbQueryParser;

    fn query_parser(&self) -> Arc<Self::QueryParser> {
        self.query_parser.clone()
    }

    async fn on_parse<C>(&self, client: &mut C, message: Parse) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let raw_name = message.name.as_deref().unwrap_or("");
        let identity = self.resolve_identity(client, &self.session_id)?;
        if self.sessions.transaction_state(self.session_id) == TransactionState::Failed
            && classify_txn_control(&message.query).is_none()
        {
            return Err(error_to_pg(
                &nodedb_types::NodeDbError::transaction_aborted().into(),
            ));
        }
        self.authorize_session_database(&identity, self.session_id)?;
        reject_multi_statement(&message.query)?;

        if !raw_name.is_empty()
            && self
                .sessions
                .contains_named_prepared(self.session_id, raw_name)
        {
            return Err(sqlstate_error(
                "42P05",
                &format!("prepared statement \"{raw_name}\" already exists"),
            ));
        }

        let parser = self.query_parser();
        let entry = match StoredStatement::parse(client, &message, parser).await? {
            Some(stmt) => Entry::Value(Arc::new(stmt)),
            None => Entry::Empty,
        };
        if raw_name.is_empty() {
            self.sessions.put_unnamed_prepared(self.session_id, entry);
        } else {
            self.sessions
                .put_named_prepared(self.session_id, raw_name.to_owned(), entry)
                .map_err(|e| sqlstate_error(e.sqlstate(), &e.to_string()))?;
        }
        client
            .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_bind<C>(&self, client: &mut C, message: Bind) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let statement_name = message.statement_name.as_deref().unwrap_or("");
        let portal_name = message
            .portal_name
            .as_deref()
            .filter(|name| !name.is_empty())
            .unwrap_or(DEFAULT_NAME);

        match self.sessions.get_prepared(self.session_id, statement_name) {
            Some(Entry::Value(statement)) => {
                let mut portal = Portal::try_new(&message, statement)?;
                portal.name = portal_name.to_owned();
                client.portal_store().put_portal(Arc::new(portal));
            }
            Some(Entry::Empty) => {
                if !message.parameters.is_empty() {
                    return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                        "ERROR".to_owned(),
                        "08P01".to_owned(),
                        format!(
                            "bind message supplies {} parameters, but prepared statement \"{statement_name}\" requires 0",
                            message.parameters.len(),
                        ),
                    ))));
                }
                client.portal_store().put_empty_portal(portal_name);
            }
            None => {
                return Err(sqlstate_error(
                    "26000",
                    &format!("prepared statement \"{statement_name}\" does not exist"),
                ));
            }
        }

        client
            .send(PgWireBackendMessage::BindComplete(BindComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_describe<C>(&self, client: &mut C, message: Describe) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => {
                let name = message.name.as_deref().unwrap_or("");
                match self.sessions.get_prepared(self.session_id, name) {
                    Some(Entry::Value(stmt)) => {
                        let describe_response = self.do_describe_statement(client, &stmt).await?;
                        send_describe_response(client, &describe_response).await?;
                    }
                    Some(Entry::Empty) => {
                        let describe_response = DescribeStatementResponse::no_data();
                        send_describe_response(client, &describe_response).await?;
                    }
                    None => {
                        return Err(sqlstate_error(
                            "26000",
                            &format!("prepared statement \"{name}\" does not exist"),
                        ));
                    }
                }
            }
            TARGET_TYPE_BYTE_PORTAL => {
                let portal_name = message
                    .name
                    .as_deref()
                    .filter(|name| !name.is_empty())
                    .unwrap_or(DEFAULT_NAME);
                match client.portal_store().get_portal(portal_name) {
                    Some(Entry::Value(portal)) => {
                        let describe_response = self.do_describe_portal(client, &portal).await?;
                        send_describe_response(client, &describe_response).await?;
                    }
                    Some(Entry::Empty) => {
                        let describe_response = DescribePortalResponse::no_data();
                        send_describe_response(client, &describe_response).await?;
                    }
                    None => return Err(PgWireError::PortalNotFound(portal_name.to_owned())),
                }
            }
            _ => return Err(PgWireError::InvalidTargetType(message.target_type)),
        }
        Ok(())
    }

    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => {
                let name = message.name.as_deref().unwrap_or("");
                self.sessions.remove_prepared(self.session_id, name);
            }
            TARGET_TYPE_BYTE_PORTAL => {
                let portal_name = message
                    .name
                    .as_deref()
                    .filter(|name| !name.is_empty())
                    .unwrap_or(DEFAULT_NAME);
                client.portal_store().rm_portal(portal_name);
            }
            _ => {}
        }
        client
            .send(PgWireBackendMessage::CloseComplete(CloseComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_execute<C>(&self, client: &mut C, message: Execute) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let result = self._on_execute(client, message).await;
        self.apply_pending_wire_portal_clear(client);
        if result.is_err() {
            self.sessions.fail_transaction(self.session_id);
        }
        self.sync_client_txn_status(client);
        result
    }

    async fn on_sync<C>(&self, client: &mut C, _message: PgSync) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        client.portal_store().rm_portal(DEFAULT_NAME);
        self.sync_client_txn_status(client);
        client
            .send(PgWireBackendMessage::ReadyForQuery(ReadyForQuery::new(
                client.transaction_status(),
            )))
            .await?;
        client.flush().await?;
        Ok(())
    }

    async fn do_query<C>(
        &self,
        client: &mut C,
        portal: &Portal<Self::Statement>,
        max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session_id = self.session_id;
        // Keep long-running prepared statements ineligible for idle teardown.
        let _in_flight = InFlightGuard::new(&self.sessions, session_id, "extended_query");

        // Same statement scope the simple-query path installs: one pinned
        // deadline for every request this statement fans out into.
        let _statement_scope = self.enter_statement_deadline(session_id);
        let _read_scope =
            crate::control::server::shared::session::read_scope::enter(&self.sessions, session_id);

        let cancel_entry = self
            .sessions
            .backend_pid(self.session_id)
            .map(|pid| self.state.cancel_registry.start_query(pid));
        let result = if let Some((flag, _guard)) = cancel_entry {
            crate::bridge::dispatch::ACTIVE_CANCEL_FLAG
                .scope(flag, self.execute_prepared(client, portal, max_rows))
                .await
        } else {
            self.execute_prepared(client, portal, max_rows).await
        };
        // Mirror the simple-query path: surface any queued NOTICE messages
        // (e.g. `truncated_before_horizon`), shaped or raised below the
        // shaper, before returning.
        for message in self
            .sessions
            .drain_notices(session_id)
            .into_iter()
            .chain(crate::control::server::shared::session::statement_notice::take())
        {
            let notice = notice_warning(&message);
            let _ = client
                .send(PgWireBackendMessage::NoticeResponse(notice))
                .await;
        }
        // Cross-shard reads the statement made join the transaction's
        // read-set.
        crate::control::server::shared::session::pending_shard_reads::record_pending(
            &self.sessions,
            session_id,
        );
        if let Ok(identity) = self.resolve_identity(client, &session_id) {
            self.flush_pending_notifications(client, &identity, session_id)
                .await;
        }
        result
    }

    async fn do_describe_statement<C>(
        &self,
        client: &mut C,
        target: &StoredStatement<Self::Statement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.describe_statement_impl(client, target).await
    }

    async fn do_describe_portal<C>(
        &self,
        client: &mut C,
        target: &Portal<Self::Statement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        self.describe_portal_impl(client, target).await
    }
}
