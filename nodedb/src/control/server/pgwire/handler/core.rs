// SPDX-License-Identifier: BUSL-1.1

//! NodeDB pgwire handler: struct definition, identity resolution,
//! permission checks, and pgwire trait impls (SimpleQueryHandler,
//! ExtendedQueryHandler).

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use futures::SinkExt;
use futures::sink::Sink;

use pgwire::api::portal::Portal;
use pgwire::api::query::ExtendedQueryHandler;
use pgwire::api::results::{DescribePortalResponse, DescribeStatementResponse, Response};
use pgwire::api::stmt::StoredStatement;
use pgwire::api::store::PortalStore;
use pgwire::api::{ClientInfo, ClientPortalStore, DEFAULT_NAME};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;
use pgwire::messages::extendedquery::{
    Close, CloseComplete, Execute, Parse, ParseComplete, Sync as PgSync, TARGET_TYPE_BYTE_PORTAL,
    TARGET_TYPE_BYTE_STATEMENT,
};
use pgwire::messages::response::ReadyForQuery;

use crate::config::auth::AuthMode;
use crate::control::planner::context::QueryContext;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::RequestId;

use super::super::types::notice_warning;
use super::in_flight::InFlightGuard;
use super::prepared::{NodeDbQueryParser, ParsedStatement};
use crate::control::server::pgwire::connection_registry::ConnectionRegistry;
use crate::control::server::shared::session::{ConnectionId, SessionId, SessionStore};

mod simple_query;

/// PostgreSQL wire protocol handler for NodeDB.
///
/// Implements `SimpleQueryHandler` + `ExtendedQueryHandler`.
/// Receives SQL strings from clients, resolves the authenticated identity,
/// checks permissions, plans via DataFusion, dispatches to the Data Plane
/// via SPSC, and returns results.
///
/// Lives on the Control Plane (Send + Sync).
pub struct NodeDbPgHandler {
    pub(crate) state: Arc<SharedState>,
    pub(super) query_ctx: QueryContext,
    query_parser: Arc<NodeDbQueryParser>,
    pub(super) auth_mode: AuthMode,
    /// Per-connection session state (transaction blocks, parameters).
    pub(crate) sessions: Arc<SessionStore>,
    /// Per-connection in-flight COPY IN restore accumulators.
    pub(crate) restore_state: Arc<crate::control::backup::RestoreState>,
    /// Per-connection open `COPY <array> FROM STDIN` loads.
    pub(crate) array_copy: Arc<super::array_copy::ArrayCopyState>,
    pub(crate) registry: Arc<ConnectionRegistry>,
    pub(crate) session_id: SessionId,
}

impl NodeDbPgHandler {
    pub fn new(state: Arc<SharedState>, auth_mode: AuthMode) -> Self {
        // Every top-level user query goes through this handler's
        // shared `query_ctx`, which acquires descriptor leases so
        // in-flight plans are protected from concurrent DDL.
        // Sub-planners (check constraints, type guards, ANALYZE,
        // procedural DML) build their own no-lease `QueryContext`
        // via `for_state`.
        let query_ctx = QueryContext::for_state_with_lease(&state);
        let sessions = Arc::new(SessionStore::new());
        let query_parser = Arc::new(NodeDbQueryParser::new(
            Arc::clone(&state),
            auth_mode.clone(),
            Arc::clone(&sessions),
            SessionId::LegacySocket(([0, 0, 0, 0], 0).into()),
        ));
        Self {
            state,
            query_ctx,
            query_parser,
            auth_mode,
            sessions,
            restore_state: Arc::new(crate::control::backup::RestoreState::new()),
            array_copy: Arc::new(super::array_copy::ArrayCopyState::new()),
            registry: Arc::new(ConnectionRegistry::new()),
            session_id: SessionId::LegacySocket(([0, 0, 0, 0], 0).into()),
        }
    }

    /// Build a handler dedicated to one accepted connection.
    ///
    /// `QueryContext` owns descriptor-lease state and is intentionally not
    /// cloneable. Each connection therefore receives a fresh context while
    /// sharing only explicitly shareable process state.
    pub(crate) fn for_connection(
        state: Arc<SharedState>,
        auth_mode: AuthMode,
        sessions: Arc<SessionStore>,
        restore_state: Arc<crate::control::backup::RestoreState>,
        array_copy: Arc<super::array_copy::ArrayCopyState>,
        registry: Arc<ConnectionRegistry>,
        connection_id: ConnectionId,
    ) -> Self {
        let session_id = SessionId::Connection(connection_id);
        Self {
            query_ctx: QueryContext::for_state_with_lease(&state),
            query_parser: Arc::new(NodeDbQueryParser::new(
                Arc::clone(&state),
                auth_mode.clone(),
                Arc::clone(&sessions),
                session_id,
            )),
            state,
            auth_mode,
            sessions,
            restore_state,
            array_copy,
            registry,
            session_id,
        }
    }

    /// Mark this connection's open transaction block failed. A no-op outside
    /// a block or in an already-failed block.
    pub(crate) fn abort_transaction_block(&self) {
        self.sessions.fail_transaction(self.session_id);
    }

    /// Synchronize pgwire's client transaction status byte from `SessionStore`.
    pub(crate) fn sync_client_txn_status<C: ClientInfo>(&self, client: &mut C) {
        let state = self.sessions.transaction_state(self.session_id);
        client.set_transaction_status(super::super::session_encode::transaction_status(state));
    }

    /// Evict extended-protocol portals and tracked prepared statements when
    /// `DISCARD ALL` ran during this query or execute step.
    pub(crate) fn apply_pending_wire_portal_clear<C>(&self, client: &mut C)
    where
        C: ClientPortalStore,
        C::PortalStore: PortalStore,
    {
        let Some(names) = self.sessions.take_wire_portal_clear(self.session_id) else {
            return;
        };
        client.portal_store().clear_portals();
        for name in names {
            client.portal_store().rm_statement(&name);
        }
    }

    /// Count one failed client request against the session's database.
    pub(crate) fn record_request_error(&self) {
        let database_id = self
            .sessions
            .get_current_database(self.session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        self.state.database_metrics.record_error(database_id);
    }

    /// Pin the deadline of one statement on this connection: the session's
    /// `statement_timeout`, else the node default. Every Control -> Data
    /// request the statement fans out into reads it. Dropping the guard
    /// restores the previous deadline.
    pub(super) fn enter_statement_deadline(
        &self,
        session_id: SessionId,
    ) -> crate::control::server::shared::session::deadline::StatementScope {
        crate::control::server::shared::session::deadline::enter(
            self.sessions.statement_timeout(session_id),
            self.state.tuning.network.default_deadline_secs,
        )
    }

    pub(super) fn next_request_id(&self) -> RequestId {
        self.state.next_request_id()
    }

    /// The stream every request of this connection joins. A handler with no
    /// accepted connection sends internal work.
    pub(super) fn request_stream(&self) -> crate::bridge::envelope::RequestStream {
        match self.session_id {
            SessionId::Connection(id) => {
                crate::bridge::envelope::RequestStream::client(self.state.node_id, id)
            }
            SessionId::LegacySocket(_) => crate::bridge::envelope::RequestStream::Internal,
        }
    }

    /// Resolve the authenticated identity from pgwire client metadata, then
    /// overlay the session's superuser tenant override (if any) onto the
    /// resolved `tenant_id`.
    ///
    /// The override is installed via `SET TENANT = '<name>' | <id> | DEFAULT`
    /// or `SET nodedb.tenant_id = <id>`; the SET handler enforces that only
    /// superuser sessions can install one and that no active transaction is
    /// in flight. Honoring it here — at the single chokepoint every query
    /// path passes through immediately after authentication — keeps every
    /// downstream `identity.tenant_id` read correct without threading the
    /// session into 13 unrelated dispatchers.
    pub(crate) fn resolve_identity<C: ClientInfo>(
        &self,
        client: &C,
        session_id: &SessionId,
    ) -> PgWireResult<AuthenticatedIdentity> {
        super::auth::resolve_session_identity(
            &self.state,
            self.auth_mode.clone(),
            &self.sessions,
            client,
            session_id,
        )
    }
}

// ── ExtendedQueryHandler ────────────────────────────────────────────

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
        let name = message
            .name
            .clone()
            .unwrap_or_else(|| DEFAULT_NAME.to_owned());

        let parser = self.query_parser();
        match StoredStatement::parse(client, &message, parser).await? {
            Some(stmt) => client.portal_store().put_statement(Arc::new(stmt)),
            None => client.portal_store().put_empty_statement(&name),
        }
        self.sessions.track_wire_statement(self.session_id, name);
        client
            .send(PgWireBackendMessage::ParseComplete(ParseComplete::new()))
            .await?;
        Ok(())
    }

    async fn on_close<C>(&self, client: &mut C, message: Close) -> PgWireResult<()>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::PortalStore: PortalStore<Statement = Self::Statement>,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let name = message.name.as_deref().unwrap_or(DEFAULT_NAME);
        match message.target_type {
            TARGET_TYPE_BYTE_STATEMENT => {
                client.portal_store().rm_statement(name);
                self.sessions.untrack_wire_statement(self.session_id, name);
            }
            TARGET_TYPE_BYTE_PORTAL => {
                client.portal_store().rm_portal(name);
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

        let result = self.execute_prepared(client, portal, max_rows).await;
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
