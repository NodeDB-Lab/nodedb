// SPDX-License-Identifier: BUSL-1.1

//! NodeDbQueryParser — pgwire `QueryParser` implementation.
//!
//! Converts incoming SQL (from a Parse message) into a `ParsedStatement`
//! with inferred parameter types, output schema, and catalog stamps.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use pgwire::api::results::FieldInfo;
use pgwire::api::stmt::QueryParser;
use pgwire::api::{ClientInfo, Type};
use pgwire::error::PgWireResult;

use crate::config::auth::AuthMode;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::handler::sql_prepared_parse::is_sql_prepared_command;
use crate::control::server::pgwire::types::error_to_pg;
use crate::control::server::pgwire::types::wire_type::TEXT_RESULTS;
use crate::control::server::shared::authorization::authorize_database;
use crate::control::server::shared::session::{SessionId, SessionStore, TransactionState};
use crate::control::state::SharedState;

use super::super::auth::{pgwire_authorization_error, resolve_session_identity};
use super::parser_schema::is_transaction_control_sql;
use super::schema_refresh::{AnalysisInput, analyze_statement, should_report_analysis_error};
use super::statement::{DescribeState, ParsedStatement};

/// Implements pgwire's `QueryParser` trait for NodeDB.
pub struct NodeDbQueryParser {
    state: Arc<SharedState>,
    auth_mode: AuthMode,
    sessions: Arc<SessionStore>,
    session_id: SessionId,
}

impl NodeDbQueryParser {
    pub fn new(
        state: Arc<SharedState>,
        auth_mode: AuthMode,
        sessions: Arc<SessionStore>,
        session_id: SessionId,
    ) -> Self {
        Self {
            state,
            auth_mode,
            sessions,
            session_id,
        }
    }
}

/// Build a [`ParsedStatement`] for either extended-protocol `Parse` or SQL `PREPARE`.
pub(in crate::control::server::pgwire::handler) async fn build_parsed_statement(
    state: &Arc<SharedState>,
    sessions: &Arc<SessionStore>,
    session_id: SessionId,
    identity: &AuthenticatedIdentity,
    sql: &str,
    types: &[Option<Type>],
) -> PgWireResult<ParsedStatement> {
    let database_id = sessions
        .get_current_database(session_id)
        .unwrap_or(crate::types::DatabaseId::DEFAULT);
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_database(identity, database_id, &emitter).map_err(pgwire_authorization_error)?;

    super::parse_refusal::reject_multi_statement(sql)?;

    if is_transaction_control_sql(sql)
        || nodedb_sql::classify_discard(sql).is_some()
        || is_sql_prepared_command(sql)
    {
        return Ok(ParsedStatement::simple(
            sql.to_owned(),
            types.to_vec(),
            Vec::new(),
            Vec::new(),
            true,
        ));
    }

    if crate::control::backup::detect(sql).is_some() {
        return Ok(ParsedStatement::simple(
            sql.to_owned(),
            types.to_vec(),
            Vec::new(),
            Vec::new(),
            false,
        ));
    }

    let analyzed = analyze_statement(AnalysisInput {
        state,
        sessions,
        session_id,
        identity,
        database_id,
        sql,
        client_types: types,
        bound_params: None,
    })
    .await?;

    if let Some(error) = &analyzed.plannable_error
        && should_report_analysis_error(error, sql, analyzed.is_dsl)
    {
        return Err(error_to_pg(error));
    }

    Ok(ParsedStatement {
        sql: sql.to_owned(),
        client_param_types: types.to_vec(),
        param_types: analyzed.param_types,
        result_columns: analyzed.result_columns,
        output_schema: analyzed.output_schema,
        is_dsl: analyzed.is_dsl,
        collection_stamps: analyzed.collection_stamps,
        describe_state: Arc::new(Mutex::new(DescribeState::default())),
    })
}

#[async_trait]
impl QueryParser for NodeDbQueryParser {
    type Statement = ParsedStatement;

    async fn parse_sql<C>(
        &self,
        client: &C,
        sql: &str,
        types: &[Option<Type>],
    ) -> PgWireResult<Option<Self::Statement>>
    where
        C: ClientInfo + Unpin + Send + Sync,
    {
        let identity = resolve_session_identity(
            &self.state,
            self.auth_mode.clone(),
            &self.sessions,
            client,
            &self.session_id,
        )?;
        // An aborted block refuses a Parse before planning or authorization,
        // as PostgreSQL does. Only transaction control can end the block.
        if self.sessions.transaction_state(self.session_id) == TransactionState::Failed
            && !is_transaction_control_sql(sql)
        {
            return Err(error_to_pg(
                &nodedb_types::NodeDbError::transaction_aborted().into(),
            ));
        }

        build_parsed_statement(
            &self.state,
            &self.sessions,
            self.session_id,
            &identity,
            sql,
            types,
        )
        .await
        .map(Some)
    }

    fn get_parameter_types(&self, stmt: &Self::Statement) -> PgWireResult<Vec<Type>> {
        Ok(stmt
            .param_types
            .iter()
            .map(|t| t.clone().unwrap_or(Type::UNKNOWN))
            .collect())
    }

    fn get_result_schema(
        &self,
        stmt: &Self::Statement,
        column_format: Option<&pgwire::api::portal::Format>,
    ) -> PgWireResult<Vec<FieldInfo>> {
        Ok(stmt.result_fields(column_format.unwrap_or(&TEXT_RESULTS)))
    }
}
