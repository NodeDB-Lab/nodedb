// SPDX-License-Identifier: BUSL-1.1

//! Open-schema `*` resolution at `Describe('S')` and `Describe('P')`.
//!
//! Resolves actual fields for `SELECT *` and `INSERT`/`UPDATE`/`DELETE ... RETURNING *`
//! on schemaless collections without leaking probe side effects.

use std::collections::HashSet;
use std::fmt::Debug;
use std::sync::Arc;

use futures::sink::Sink;
use futures::{SinkExt, StreamExt};
use nodedb_types::Value;
use pgwire::api::portal::Portal;
use pgwire::api::results::{FieldFormat, FieldInfo, QueryResponse, Response};
use pgwire::api::{ClientInfo, ClientPortalStore};
use pgwire::error::{PgWireError, PgWireResult};
use pgwire::messages::PgWireBackendMessage;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::types::notice_warning;
use crate::control::server::pgwire::types::wire_type::TEXT_RESULTS;
use crate::control::server::response_shape::types::{DdlColType, ShapedRow};

use super::super::core::NodeDbPgHandler;
use super::super::in_flight::InFlightGuard;
use super::super::routing::result_shaping::ResultShaping;
use super::open_star_ast::{
    build_relaxed_select_probe_sql, collect_plan_collections, is_safe_read_for_portal_start,
    quote_ident,
};
use super::open_star_probe::{
    OpenStarWriteSpec, classify_write_for_open_star, expand_open_star_from_discovered,
    expand_open_star_schema, pg_type_to_ddl_col_type, result_columns_from_field_infos,
};
use super::schema_refresh::{AnalyzedStatement, result_signature};
use super::statement::{DescribedOutput, ParsedStatement, ResultColumn};

/// Resolve concrete result columns for an open-schema `*` statement during `Describe('S')`.
pub(super) async fn resolve_open_star_statement(
    handler: &NodeDbPgHandler,
    identity: &AuthenticatedIdentity,
    live: &AnalyzedStatement,
    sql: &str,
) -> PgWireResult<DescribedOutput> {
    let mut columns = if let Some(write_spec) =
        classify_write_for_open_star(sql, &live.plans, &live.output_schema, None)
    {
        resolve_open_star_write(handler, identity, live, write_spec, false).await
    } else {
        resolve_open_star_select_probe(handler, identity, live, sql).await
    };

    if columns.is_empty() {
        columns = live.result_columns.clone();
    }

    Ok(DescribedOutput {
        signature: result_signature(live),
        param_types: live.param_types.clone(),
        fixed_star: !columns.is_empty(),
        result_columns: columns,
        portal_formats: None,
    })
}

/// Resolve concrete result columns (and start the portal for pure `SELECT *`)
/// during `Describe('P')` when `Describe('S')` did not previously run.
pub(super) async fn resolve_open_star_portal<C>(
    handler: &NodeDbPgHandler,
    client: &mut C,
    identity: &AuthenticatedIdentity,
    target: &Portal<ParsedStatement>,
    live: &AnalyzedStatement,
    params: &[nodedb_sql::ParamValue],
) -> PgWireResult<DescribedOutput>
where
    C: ClientInfo + ClientPortalStore + Sink<PgWireBackendMessage> + Unpin + Send + Sync,
    C::Error: Debug,
    PgWireError: From<<C as Sink<PgWireBackendMessage>>::Error>,
{
    let sql = &target.statement.statement.sql;
    let session_id = handler.session_id;
    let database_id = handler
        .sessions
        .get_current_database(session_id)
        .unwrap_or(crate::types::DatabaseId::DEFAULT);

    if is_safe_read_for_portal_start(sql, &live.plans) {
        if let Some(binding) = handler.sessions.binding(session_id) {
            binding.set_statement_text(sql);
        }
        let _audit_scope =
            crate::control::server::shared::session::audit_context::AuditScope::statement(
                identity, sql,
            );
        handler
            .admit_statement(identity, session_id, database_id)
            .await?;

        let result = {
            let _in_flight = InFlightGuard::new(&handler.sessions, session_id, "describe_portal");
            let _statement_scope = handler.enter_statement_deadline(session_id);
            let _read_scope = crate::control::server::shared::session::read_scope::enter(
                &handler.sessions,
                session_id,
            );
            handler
                .execute_planned_sql_with_params(
                    identity,
                    sql,
                    identity.tenant_id,
                    session_id,
                    params,
                    ResultShaping {
                        projection: Some(&live.output_schema),
                        formats: &target.result_column_format,
                    },
                )
                .await
        };

        for message in handler
            .sessions
            .drain_notices(session_id)
            .into_iter()
            .chain(crate::control::server::shared::session::statement_notice::take())
        {
            let _ = client
                .send(PgWireBackendMessage::NoticeResponse(notice_warning(
                    &message,
                )))
                .await;
        }
        crate::control::server::shared::session::pending_shard_reads::record_pending(
            &handler.sessions,
            session_id,
        );

        let mut responses = result?;
        if let Some(Response::Query(mut qr)) = responses.pop() {
            let mut fields = qr.row_schema().as_ref().clone();
            if fields.len() == 1
                && fields[0].name() == "result"
                && !live.result_columns.iter().any(|c| c.name == "result")
            {
                match qr.data_rows.next().await {
                    None => {
                        fields.clear();
                        qr = QueryResponse::new(Arc::new(Vec::new()), futures::stream::empty());
                    }
                    Some(first) => {
                        let schema = Arc::clone(&qr.row_schema);
                        let rest = qr.data_rows;
                        qr = QueryResponse::new(
                            schema,
                            futures::stream::once(std::future::ready(first)).chain(rest),
                        );
                    }
                }
            }
            let portal_formats = if fields.is_empty() {
                None
            } else {
                Some(
                    fields
                        .iter()
                        .map(|f| matches!(f.format(), FieldFormat::Binary) as i16)
                        .collect(),
                )
            };
            target.start(qr).await;
            let result_columns = result_columns_from_field_infos(&fields, &live.output_schema);
            return Ok(DescribedOutput {
                signature: result_signature(live),
                param_types: live.param_types.clone(),
                fixed_star: !fields.is_empty(),
                result_columns,
                portal_formats,
            });
        }
    }

    let mut columns = if let Some(write_spec) =
        classify_write_for_open_star(sql, &live.plans, &live.output_schema, Some(params))
    {
        resolve_open_star_write(handler, identity, live, write_spec, true).await
    } else {
        resolve_open_star_select_probe(handler, identity, live, sql).await
    };

    if columns.is_empty() {
        columns = live.result_columns.clone();
    }

    Ok(DescribedOutput {
        signature: result_signature(live),
        param_types: live.param_types.clone(),
        fixed_star: !columns.is_empty(),
        result_columns: columns,
        portal_formats: None,
    })
}

async fn resolve_open_star_select_probe(
    handler: &NodeDbPgHandler,
    identity: &AuthenticatedIdentity,
    live: &AnalyzedStatement,
    sql: &str,
) -> Vec<ResultColumn> {
    if let Some(probe_sql) = build_relaxed_select_probe_sql(sql, &live.param_types)
        && let Some(fields) =
            probe_read_query_fields(handler, identity, &probe_sql, &TEXT_RESULTS).await
        && !fields.is_empty()
    {
        return result_columns_from_field_infos(&fields, &live.output_schema);
    }

    let collections = collect_plan_collections(&live.plans);
    let mut discovered: Vec<(String, DdlColType)> = Vec::new();
    let mut seen = HashSet::new();
    for collection in &collections {
        let probe_sql = format!("SELECT * FROM {} LIMIT 64", quote_ident(collection));
        if let Some(fields) =
            probe_read_query_fields(handler, identity, &probe_sql, &TEXT_RESULTS).await
        {
            for field in fields {
                if seen.insert(field.name().to_owned()) {
                    discovered.push((
                        field.name().to_owned(),
                        pg_type_to_ddl_col_type(field.datatype()),
                    ));
                }
            }
        }
    }
    if discovered.is_empty() {
        return Vec::new();
    }
    expand_open_star_from_discovered(&live.output_schema, &discovered)
}

async fn resolve_open_star_write(
    handler: &NodeDbPgHandler,
    identity: &AuthenticatedIdentity,
    live: &AnalyzedStatement,
    spec: OpenStarWriteSpec,
    for_portal: bool,
) -> Vec<ResultColumn> {
    match spec {
        OpenStarWriteSpec::InsertOnly { rows } => {
            expand_open_star_schema(&live.output_schema, &rows)
        }
        OpenStarWriteSpec::InsertAndMerge {
            rows,
            collection,
            probe_sqls,
        } => {
            let mut merged_rows = rows;
            let mut probed = probe_first_non_empty(handler, identity, &probe_sqls).await;
            if probed.is_empty() && !for_portal {
                let fallback = format!("SELECT * FROM {} LIMIT 64", quote_ident(&collection));
                probed = probe_first_non_empty(handler, identity, &[fallback]).await;
            }
            if !probed.is_empty() {
                let extra_keys: Vec<String> = probed.into_iter().map(|(k, _)| k).collect();
                for row in &mut merged_rows {
                    for k in &extra_keys {
                        row.entry(k.clone()).or_insert(Value::Null);
                    }
                }
                if merged_rows.is_empty() {
                    let mut row = ShapedRow::new();
                    for k in extra_keys {
                        row.insert(k, Value::Null);
                    }
                    merged_rows.push(row);
                }
            }
            expand_open_star_schema(&live.output_schema, &merged_rows)
        }
        OpenStarWriteSpec::ProbeExisting {
            collection,
            assignments,
            probe_sqls,
        } => {
            let mut probed = probe_first_non_empty(handler, identity, &probe_sqls).await;
            if probed.is_empty() && !for_portal && !probe_sqls.is_empty() {
                let fallback = format!("SELECT * FROM {} LIMIT 64", quote_ident(&collection));
                probed = probe_first_non_empty(handler, identity, &[fallback]).await;
            }
            if probed.is_empty() && for_portal {
                // Bound portal matched zero rows: keep declared columns rather than guessing
                // fields from unrelated rows in the collection.
                return live.result_columns.clone();
            }
            let mut row = ShapedRow::new();
            for (k, _) in probed {
                row.insert(k, Value::Null);
            }
            if !row.is_empty() || !assignments.is_empty() {
                let id_col =
                    crate::control::server::response_shape::schema::OutputSchema::identity_column(
                        Some(&live.output_schema),
                    );
                row.entry(id_col.to_owned()).or_insert(Value::Null);
                for col in assignments {
                    row.entry(col).or_insert(Value::Null);
                }
                expand_open_star_schema(&live.output_schema, &[row])
            } else {
                Vec::new()
            }
        }
    }
}

async fn probe_first_non_empty(
    handler: &NodeDbPgHandler,
    identity: &AuthenticatedIdentity,
    probe_sqls: &[String],
) -> Vec<(String, DdlColType)> {
    for probe_sql in probe_sqls {
        if let Some(fields) =
            probe_read_query_fields(handler, identity, probe_sql, &TEXT_RESULTS).await
            && !fields.is_empty()
        {
            return fields
                .into_iter()
                .map(|f| (f.name().to_owned(), pg_type_to_ddl_col_type(f.datatype())))
                .collect();
        }
    }
    Vec::new()
}

async fn probe_read_query_fields(
    handler: &NodeDbPgHandler,
    identity: &AuthenticatedIdentity,
    probe_sql: &str,
    formats: &pgwire::api::portal::Format,
) -> Option<Vec<FieldInfo>> {
    let session_id = handler.session_id;
    let _in_flight = InFlightGuard::new(&handler.sessions, session_id, "describe_probe");
    let _statement_scope = handler.enter_statement_deadline(session_id);
    let _read_scope =
        crate::control::server::shared::session::read_scope::enter(&handler.sessions, session_id);
    let result = handler
        .execute_planned_sql_with_params(
            identity,
            probe_sql,
            identity.tenant_id,
            session_id,
            &[],
            ResultShaping {
                projection: None,
                formats,
            },
        )
        .await;
    let _ = handler.sessions.drain_notices(session_id);
    let _ = crate::control::server::shared::session::statement_notice::take();
    let _ = crate::control::server::shared::session::pending_shard_reads::take();
    let mut responses = result.ok()?;
    match responses.pop() {
        Some(Response::Query(mut qr)) => {
            if qr.row_schema.len() == 1
                && qr.row_schema[0].name() == "result"
                && qr.data_rows.next().await.is_none()
            {
                return Some(Vec::new());
            }
            Some(qr.row_schema().as_ref().clone())
        }
        _ => None,
    }
}
