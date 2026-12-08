// SPDX-License-Identifier: BUSL-1.1

//! Describe overrides for prepared statements and portals.
//!
//! Re-resolves live catalog metadata on every Describe message so DDL changes
//! after `Parse` are never hidden behind stale schemas, and resolves open-schema
//! `*` fields so extended-protocol `RowDescription`s match executed rows.

use std::fmt::Debug;

use futures::sink::Sink;
use pgwire::api::portal::Portal;
use pgwire::api::results::{DescribePortalResponse, DescribeResponse, DescribeStatementResponse};
use pgwire::api::stmt::StoredStatement;
use pgwire::api::{ClientInfo, ClientPortalStore, Type};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;

use crate::control::server::pgwire::handler::sql_prepared_parse::is_sql_prepared_command;
use crate::control::server::pgwire::types::error_to_pg;
use crate::control::server::pgwire::types::wire_type::TEXT_RESULTS;
use crate::control::server::shared::session::TransactionState;

use super::super::core::NodeDbPgHandler;
use super::open_star_describe::{resolve_open_star_portal, resolve_open_star_statement};
use super::param_bind::convert_portal_params;
use super::parser_schema::is_transaction_control_sql;
use super::schema_refresh::{
    AnalysisInput, analyze_statement, build_origin_catalog, check_result_compatibility,
    compute_param_types, result_signature, should_report_analysis_error, stamps_changed,
};
use super::statement::{DescribedOutput, ParsedStatement};

fn merged_param_types(client_types: &[Option<Type>], server_types: &[Option<Type>]) -> Vec<Type> {
    let max_len = server_types.len().max(client_types.len());
    (0..max_len)
        .map(|i| {
            let client = client_types.get(i).and_then(|t| t.clone());
            let server = server_types.get(i).and_then(|t| t.clone());
            client.or(server).unwrap_or(Type::UNKNOWN)
        })
        .collect()
}

fn portal_response(
    columns: &[super::statement::ResultColumn],
    portal_formats: Option<&[i16]>,
    formats: &pgwire::api::portal::Format,
) -> DescribePortalResponse {
    if columns.is_empty() {
        DescribePortalResponse::no_data()
    } else if let Some(codes) = portal_formats {
        let override_formats = pgwire::api::portal::Format::Individual(codes.to_vec());
        DescribePortalResponse::new(ParsedStatement::fields_for_columns(
            columns,
            &override_formats,
        ))
    } else {
        DescribePortalResponse::new(ParsedStatement::fields_for_columns(columns, formats))
    }
}

impl NodeDbPgHandler {
    /// Describe a prepared statement: return parameter types + result columns.
    ///
    /// Called by pgwire when a `Describe('S')` message arrives. Returns
    /// `ParameterDescription` + `RowDescription` (or `NoData` for DML).
    pub(crate) async fn describe_statement_impl<C>(
        &self,
        client: &mut C,
        target: &StoredStatement<ParsedStatement>,
    ) -> PgWireResult<DescribeStatementResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let stmt = &target.statement;
        if is_transaction_control_sql(&stmt.sql)
            || nodedb_sql::classify_discard(&stmt.sql).is_some()
            || is_sql_prepared_command(&stmt.sql)
            || crate::control::backup::detect(&stmt.sql).is_some()
        {
            return Ok(DescribeStatementResponse::new(
                merged_param_types(&target.parameter_types, &stmt.param_types),
                stmt.result_fields(&TEXT_RESULTS),
            ));
        }

        let session_id = self.session_id;
        let identity = self.resolve_identity(client, &session_id)?;
        if self.sessions.transaction_state(session_id) == TransactionState::Failed
            && !is_transaction_control_sql(&stmt.sql)
        {
            return Err(error_to_pg(
                &nodedb_types::NodeDbError::transaction_aborted().into(),
            ));
        }
        self.authorize_session_database(&identity, session_id)?;
        let database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);

        let live = analyze_statement(AnalysisInput {
            state: &self.state,
            sessions: &self.sessions,
            session_id,
            identity: &identity,
            database_id,
            sql: &stmt.sql,
            client_types: &target.parameter_types,
            bound_params: None,
        })
        .await?;

        if stamps_changed(&stmt.collection_stamps, &live.collection_stamps) {
            self.sessions.clear_plan_cache(session_id);
        }

        if let Some(error) = &live.plannable_error
            && should_report_analysis_error(error, &stmt.sql, live.is_dsl)
        {
            return Err(error_to_pg(error));
        }

        let live_sig = result_signature(&live);
        if let Some(committed) = stmt.statement_describe() {
            if live.has_live_schema {
                check_result_compatibility(&committed.signature, &live_sig, committed.fixed_star)?;
            }
            return Ok(DescribeStatementResponse::new(
                merged_param_types(&target.parameter_types, &committed.param_types),
                ParsedStatement::fields_for_columns(&committed.result_columns, &TEXT_RESULTS),
            ));
        }

        let described =
            if !live.is_dsl && live.output_schema.is_star && !live.output_schema.star.expanded {
                resolve_open_star_statement(self, &identity, &live, &stmt.sql).await?
            } else {
                DescribedOutput {
                    signature: live_sig,
                    param_types: live.param_types.clone(),
                    result_columns: live.result_columns.clone(),
                    fixed_star: false,
                    portal_formats: None,
                }
            };
        stmt.record_statement_describe(described.clone());

        Ok(DescribeStatementResponse::new(
            merged_param_types(&target.parameter_types, &described.param_types),
            ParsedStatement::fields_for_columns(&described.result_columns, &TEXT_RESULTS),
        ))
    }

    /// Describe a portal: return result columns.
    ///
    /// Called by pgwire when a `Describe('P')` message arrives after Bind.
    /// When `Describe('S')` was not run first, resolves current catalog schema
    /// (and open-schema fields for `*`) using the portal's bound parameters.
    pub(crate) async fn describe_portal_impl<C>(
        &self,
        client: &mut C,
        target: &Portal<ParsedStatement>,
    ) -> PgWireResult<DescribePortalResponse>
    where
        C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
        C::Error: Debug,
        PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
    {
        let stmt = &target.statement.statement;
        if is_transaction_control_sql(&stmt.sql)
            || nodedb_sql::classify_discard(&stmt.sql).is_some()
            || is_sql_prepared_command(&stmt.sql)
            || crate::control::backup::detect(&stmt.sql).is_some()
        {
            if stmt.result_columns.is_empty() {
                return Ok(DescribePortalResponse::no_data());
            }
            return Ok(portal_response(
                &stmt.result_columns,
                None,
                &target.result_column_format,
            ));
        }

        let session_id = self.session_id;
        let identity = self.resolve_identity(client, &session_id)?;
        if self.sessions.transaction_state(session_id) == TransactionState::Failed
            && !is_transaction_control_sql(&stmt.sql)
        {
            return Err(error_to_pg(
                &nodedb_types::NodeDbError::transaction_aborted().into(),
            ));
        }
        self.authorize_session_database(&identity, session_id)?;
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
            compute_param_types(&stmt.sql, &target.statement.parameter_types, &catalog)
        };
        let params = convert_portal_params(
            &target.parameters,
            &param_types_for_bind,
            &target.parameter_format,
        )?;

        let live = analyze_statement(AnalysisInput {
            state: &self.state,
            sessions: &self.sessions,
            session_id,
            identity: &identity,
            database_id,
            sql: &stmt.sql,
            client_types: &target.statement.parameter_types,
            bound_params: Some(&params),
        })
        .await?;

        if stamps_changed(&stmt.collection_stamps, &live.collection_stamps) {
            self.sessions.clear_plan_cache(session_id);
        }

        if let Some(error) = &live.plannable_error
            && should_report_analysis_error(error, &stmt.sql, live.is_dsl)
        {
            return Err(error_to_pg(error));
        }

        let live_sig = result_signature(&live);
        if let Some(stmt_desc) = stmt.statement_describe() {
            if live.has_live_schema {
                check_result_compatibility(&stmt_desc.signature, &live_sig, stmt_desc.fixed_star)?;
            }
            stmt.record_portal_describe(target, stmt_desc.clone());
            return Ok(portal_response(
                &stmt_desc.result_columns,
                stmt_desc.portal_formats.as_deref(),
                &target.result_column_format,
            ));
        }

        if let Some(portal_desc) = stmt.portal_describe(target) {
            if live.has_live_schema {
                check_result_compatibility(
                    &portal_desc.signature,
                    &live_sig,
                    portal_desc.fixed_star,
                )?;
            }
            return Ok(portal_response(
                &portal_desc.result_columns,
                portal_desc.portal_formats.as_deref(),
                &target.result_column_format,
            ));
        }

        let described =
            if !live.is_dsl && live.output_schema.is_star && !live.output_schema.star.expanded {
                resolve_open_star_portal(self, client, &identity, target, &live, &params).await?
            } else {
                DescribedOutput {
                    signature: live_sig,
                    param_types: live.param_types.clone(),
                    result_columns: live.result_columns.clone(),
                    fixed_star: false,
                    portal_formats: None,
                }
            };
        stmt.record_portal_describe(target, described.clone());

        Ok(portal_response(
            &described.result_columns,
            described.portal_formats.as_deref(),
            &target.result_column_format,
        ))
    }
}
