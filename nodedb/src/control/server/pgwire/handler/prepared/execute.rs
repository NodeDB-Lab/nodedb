// SPDX-License-Identifier: BUSL-1.1

//! Execute a prepared statement from an extended query portal.
//!
//! Binds parameter values from the portal into the SQL, re-validates live
//! catalog metadata after DDL changes, and executes through the same planned
//! pipeline as SimpleQuery.

use std::fmt::Debug;

use futures::sink::Sink;
use pgwire::api::portal::Portal;
use pgwire::api::results::Response;
use pgwire::api::{ClientInfo, ClientPortalStore};
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;

use crate::control::server::pgwire::handler::sql_prepared_parse::is_sql_prepared_command;
use crate::control::server::pgwire::types::error_to_pg;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::shared::session::TransactionState;

use super::super::core::NodeDbPgHandler;
use super::super::routing::result_shaping::ResultShaping;
use super::param_bind::convert_portal_params;
use super::parser_schema::is_transaction_control_sql;
use super::schema_refresh::{
    AnalysisInput, analyze_statement, build_origin_catalog, check_result_compatibility,
    compute_param_types, result_signature, should_report_analysis_error, stamps_changed,
};
use super::statement::{ParsedStatement, concrete_projection};
use nodedb_sql::txn_control::classify as classify_txn_control;

impl NodeDbPgHandler {
    /// Execute a prepared statement from a portal.
    ///
    /// Called by the `ExtendedQueryHandler::do_query` implementation.
    /// Binds parameters at the AST level (not SQL text substitution), then
    /// plans and dispatches through the standard pipeline.
    pub(crate) async fn execute_prepared<C>(
        &self,
        _client: &mut C,
        portal: &Portal<ParsedStatement>,
        _max_rows: usize,
    ) -> PgWireResult<Response>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let session_id = self.session_id;
        let identity = self.resolve_identity(_client, &session_id)?;
        let stmt = &portal.statement.statement;
        if let Some(binding) = self.sessions.binding(session_id) {
            binding.set_statement_text(&stmt.sql);
        }

        // An aborted transaction block refuses every statement until it ends,
        // the same gate Parse and the simple-query path apply.
        if self.sessions.transaction_state(session_id) == TransactionState::Failed
            && classify_txn_control(&stmt.sql).is_none()
        {
            return Err(error_to_pg(
                &nodedb_types::NodeDbError::transaction_aborted().into(),
            ));
        }

        self.authorize_session_database(&identity, session_id)?;
        let tenant_id = identity.tenant_id;

        let _audit_scope =
            crate::control::server::shared::session::audit_context::AuditScope::statement(
                &identity, &stmt.sql,
            );

        if let Some(intent) = crate::control::backup::detect(&stmt.sql) {
            return self.intent_to_response(&identity, session_id, intent).await;
        }

        if is_sql_prepared_command(&stmt.sql) {
            if !portal.parameters.is_empty() {
                return Err(PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".into(),
                    "08P01".into(),
                    format!(
                        "bind message supplies {} parameters, but statement requires 0",
                        portal.parameters.len()
                    ),
                ))));
            }
            let mut results = self
                .execute_sql(
                    &identity,
                    session_id,
                    &stmt.sql,
                    &portal.result_column_format,
                )
                .await?;
            return Ok(results.pop().unwrap_or(Response::EmptyQuery));
        }

        if is_transaction_control_sql(&stmt.sql)
            || nodedb_sql::classify_discard(&stmt.sql).is_some()
        {
            let params = convert_portal_params(
                &portal.parameters,
                &stmt.param_types,
                &portal.parameter_format,
            )?;
            let bound = nodedb_sql::dsl_bind::bind_dsl(&stmt.sql, &params).map_err(|e| {
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".into(),
                    "42601".into(),
                    format!("DSL parameter bind: {e}"),
                )))
            })?;
            let mut results = self
                .execute_sql(
                    &identity,
                    session_id,
                    bound.as_str(),
                    &portal.result_column_format,
                )
                .await?;
            return Ok(results.pop().unwrap_or(Response::EmptyQuery));
        }

        let database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);

        let param_types_for_bind = if let Some(stmt_desc) = stmt.statement_describe() {
            stmt_desc.param_types
        } else {
            let client_encoding = self
                .sessions
                .get_parameter(session_id, "client_encoding")
                .unwrap_or_else(|| "UTF8".to_owned());
            let catalog =
                build_origin_catalog(&self.state, &identity, database_id, &client_encoding);
            compute_param_types(&stmt.sql, &portal.statement.parameter_types, &catalog)
        };
        let params = convert_portal_params(
            &portal.parameters,
            &param_types_for_bind,
            &portal.parameter_format,
        )?;

        let live = analyze_statement(AnalysisInput {
            state: &self.state,
            sessions: &self.sessions,
            session_id,
            identity: &identity,
            database_id,
            sql: &stmt.sql,
            client_types: &portal.statement.parameter_types,
            bound_params: Some(&params),
        })
        .await?;

        if stamps_changed(&stmt.collection_stamps, &live.collection_stamps) {
            self.sessions.clear_plan_cache(session_id);
        }

        let live_sig = result_signature(&live);
        if let Some(stmt_desc) = stmt.statement_describe() {
            if let Some(error) = &live.plannable_error
                && should_report_analysis_error(error, &stmt.sql, live.is_dsl)
            {
                return Err(error_to_pg(error));
            }
            if live.has_live_schema {
                check_result_compatibility(&stmt_desc.signature, &live_sig, stmt_desc.fixed_star)?;
            }
        }
        if let Some(portal_desc) = stmt.portal_describe(portal) {
            if let Some(error) = &live.plannable_error
                && should_report_analysis_error(error, &stmt.sql, live.is_dsl)
            {
                return Err(error_to_pg(error));
            }
            if live.has_live_schema {
                check_result_compatibility(
                    &portal_desc.signature,
                    &live_sig,
                    portal_desc.fixed_star,
                )?;
            }
        }

        if live.is_dsl {
            let bound = nodedb_sql::dsl_bind::bind_dsl(&stmt.sql, &params).map_err(|e| {
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    "ERROR".into(),
                    "42601".into(),
                    format!("DSL parameter bind: {e}"),
                )))
            })?;
            let mut results = self
                .execute_sql(
                    &identity,
                    session_id,
                    bound.as_str(),
                    &portal.result_column_format,
                )
                .await?;
            return Ok(results.pop().unwrap_or(Response::EmptyQuery));
        }

        self.admit_statement(&identity, session_id, database_id)
            .await?;

        // Honour concrete columns committed on Describe('P') / Describe('S')
        // (`is_star: false` so DataRows match the wire RowDescription); otherwise
        // preserve `live.output_schema` including `is_star: true` so schemaless
        // stars derive every row field dynamically like simple protocol.
        let projection: Option<OutputSchema> =
            if let Some(portal_desc) = stmt.portal_describe(portal) {
                concrete_projection(&portal_desc.result_columns, &live.output_schema)
            } else if let Some(stmt_desc) = stmt.statement_describe() {
                concrete_projection(&stmt_desc.result_columns, &live.output_schema)
            } else if live.output_schema.is_star || !live.output_schema.columns.is_empty() {
                Some(live.output_schema.clone())
            } else {
                None
            };

        let mut results = self
            .execute_planned_sql_with_params(
                &identity,
                &stmt.sql,
                tenant_id,
                session_id,
                &params,
                ResultShaping {
                    projection: projection.as_ref(),
                    formats: &portal.result_column_format,
                },
            )
            .await?;
        Ok(results.pop().unwrap_or(Response::EmptyQuery))
    }
}
