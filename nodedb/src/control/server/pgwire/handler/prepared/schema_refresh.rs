// SPDX-License-Identifier: BUSL-1.1

//! Live catalog re-analysis for extended-protocol prepared statements.
//!
//! Named statements parsed before `ALTER TABLE` or `DROP` / `CREATE` must
//! re-resolve against the current catalog on Describe and Execute rather than
//! returning stale `RowDescription` metadata or reading dropped columns.

use std::sync::Arc;

use nodedb_cluster::DescriptorKind;
use nodedb_sql::SqlCatalog;
use nodedb_types::error::sqlstate;
use pgwire::api::Type;
use pgwire::error::PgWireResult;

use crate::control::planner::catalog_adapter::OriginCatalog;
use crate::control::planner::context::{
    PermissionTreeSource, PlanSecurityContext, PlanSqlWithRlsParams, QueryContext,
};
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::pgwire::handler::sql_prepared_parse::is_sql_prepared_command;
use crate::control::server::pgwire::types::{error_to_pg, error_to_sqlstate, sqlstate_error};
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::shared::authorization::authorize_task_set;
use crate::control::server::shared::returning;
use crate::control::server::shared::session::{SessionId, SessionStore};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::auth::pgwire_authorization_error;
use super::dsl_columns::resolve_dsl;
use super::param_infer_wire::{describe_params, inferred_param_type};
use super::parse_refusal::reported_at_parse;
use super::parser_schema::{
    count_placeholders, is_dsl_statement, is_transaction_control_sql,
    substitute_placeholders_with_null,
};
use super::statement::{CollectionStamp, ResultColumn, ResultSignature};

/// Inputs for analyzing a prepared SQL string against the live catalog.
pub(super) struct AnalysisInput<'a> {
    pub state: &'a Arc<SharedState>,
    pub sessions: &'a Arc<SessionStore>,
    pub session_id: SessionId,
    pub identity: &'a AuthenticatedIdentity,
    pub database_id: DatabaseId,
    pub sql: &'a str,
    pub client_types: &'a [Option<Type>],
    pub bound_params: Option<&'a [nodedb_sql::ParamValue]>,
}

/// Result of resolving a statement against the current catalog.
#[derive(Debug)]
pub(super) struct AnalyzedStatement {
    pub param_types: Vec<Option<Type>>,
    pub result_columns: Vec<ResultColumn>,
    pub output_schema: OutputSchema,
    pub is_dsl: bool,
    pub has_live_schema: bool,
    pub plans: Vec<nodedb_sql::types::SqlPlan>,
    pub collection_stamps: Vec<CollectionStamp>,
    pub plannable_error: Option<crate::Error>,
}

/// Build the tenant- and database-scoped `OriginCatalog` in Describe mode.
pub(super) fn build_origin_catalog(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    client_encoding: &str,
) -> OriginCatalog {
    OriginCatalog::new(
        Arc::clone(&state.credentials),
        state.array_catalog.clone(),
        identity.tenant_id.as_u64(),
        database_id,
        Some(Arc::clone(&state.retention_policy_registry)),
    )
    .with_sequence_registry(Arc::clone(&state.sequence_registry))
    .with_session_users(&identity.username, &identity.username)
    .with_client_encoding(client_encoding)
    .describing()
}

/// Compute wire parameter types from client declarations + live SQL inference.
pub(super) fn compute_param_types(
    sql: &str,
    client_types: &[Option<Type>],
    catalog: &dyn SqlCatalog,
) -> Vec<Option<Type>> {
    let param_count = count_placeholders(sql);
    let mut param_types = vec![None; param_count.max(client_types.len())];
    for (index, client_type) in client_types.iter().enumerate() {
        if let Some(client_type) = client_type {
            param_types[index] = Some(client_type.clone());
        }
    }
    let inferred = nodedb_sql::infer_placeholder_types(sql, catalog);
    if inferred.len() > param_types.len() {
        param_types.resize(inferred.len(), None);
    }
    for (slot, ty) in param_types.iter_mut().zip(inferred.iter()) {
        if slot.is_none() {
            *slot = ty.as_ref().and_then(inferred_param_type);
        }
    }
    param_types
}

/// Convert an `OutputSchema` column slice into `ResultColumn`s.
pub(super) fn result_columns_from_schema(schema: &OutputSchema) -> Vec<ResultColumn> {
    schema.columns.iter().map(ResultColumn::from).collect()
}

/// Extract the comparable `ResultSignature` for compatibility checks.
pub(super) fn result_signature(analyzed: &AnalyzedStatement) -> ResultSignature {
    ResultSignature {
        columns: analyzed.result_columns.clone(),
        is_star: analyzed.output_schema.is_star,
        expanded: analyzed.output_schema.star.expanded,
        declared_key: analyzed.output_schema.declared_key.clone(),
        collection_stamps: analyzed.collection_stamps.clone(),
    }
}

/// Return true if any tracked collection changed incarnation or descriptor version.
pub(super) fn stamps_changed(previous: &[CollectionStamp], current: &[CollectionStamp]) -> bool {
    previous != current
}

/// Return true when a planning error must surface at Parse / Describe rather
/// than deferring to Execute.
pub(super) fn should_report_analysis_error(error: &crate::Error, sql: &str, is_dsl: bool) -> bool {
    let state = error_to_sqlstate(error).1;
    !is_dsl
        && !crate::control::planner::sql_plan_convert::convert::is_metadata_refusal(error)
        && reported_at_parse(state, count_placeholders(sql) > 0)
}

/// Reject DDL-induced result type drift after `RowDescription` was committed
/// on the wire (SQLSTATE `0A000`, `"cached plan must not change result type"`).
///
/// Without DDL on any referenced collection, differences between Describe
/// (NULL placeholders) and Execute (bound parameter values) only reflect
/// runtime parameter substitution rather than catalog drift.
pub(super) fn check_result_compatibility(
    committed: &ResultSignature,
    live: &ResultSignature,
    committed_fixed_star: bool,
) -> PgWireResult<()> {
    if !stamps_changed(&committed.collection_stamps, &live.collection_stamps) {
        return Ok(());
    }
    let open_star = committed_fixed_star || (committed.is_star && !committed.expanded);
    let incompatible = committed.columns != live.columns
        || committed.is_star != live.is_star
        || committed.expanded != live.expanded
        || committed.declared_key != live.declared_key
        || (open_star
            && incarnations_differ(&committed.collection_stamps, &live.collection_stamps));
    if incompatible {
        return Err(sqlstate_error(
            sqlstate::FEATURE_NOT_SUPPORTED,
            "cached plan must not change result type",
        ));
    }
    Ok(())
}

/// Analyze `input.sql` against the live catalog, returning plans, types,
/// schema, active collection stamps, and any non-auth planning error.
pub(super) async fn analyze_statement(input: AnalysisInput<'_>) -> PgWireResult<AnalyzedStatement> {
    let AnalysisInput {
        state,
        sessions,
        session_id,
        identity,
        database_id,
        sql,
        client_types,
        bound_params,
    } = input;

    if is_transaction_control_sql(sql)
        || nodedb_sql::classify_discard(sql).is_some()
        || is_sql_prepared_command(sql)
    {
        return Ok(AnalyzedStatement {
            param_types: Vec::new(),
            result_columns: Vec::new(),
            output_schema: OutputSchema::default(),
            is_dsl: true,
            has_live_schema: false,
            plans: Vec::new(),
            collection_stamps: Vec::new(),
            plannable_error: None,
        });
    }

    if crate::control::backup::detect(sql).is_some() {
        return Ok(AnalyzedStatement {
            param_types: Vec::new(),
            result_columns: Vec::new(),
            output_schema: OutputSchema::default(),
            is_dsl: false,
            has_live_schema: false,
            plans: Vec::new(),
            collection_stamps: Vec::new(),
            plannable_error: None,
        });
    }

    let client_encoding = sessions
        .get_parameter(session_id, "client_encoding")
        .unwrap_or_else(|| "UTF8".to_owned());
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    let auth_outcome = authorize_plannable_sql(
        state,
        sql,
        identity,
        database_id,
        &client_encoding,
        &emitter,
    )
    .await?;

    let is_dsl_hint = is_dsl_statement(sql);
    let mut plannable_error = auth_outcome.err();
    let should_plan = match &plannable_error {
        None => true,
        Some(err) => !should_report_analysis_error(err, sql, is_dsl_hint) && bound_params.is_some(),
    };

    let catalog = build_origin_catalog(state, identity, database_id, &client_encoding);
    let param_types = compute_param_types(sql, client_types, &catalog);

    let (has_live_schema, plans, result_columns, output_schema, collection_stamps) = if should_plan
    {
        if let Some((plans, result_columns, output_schema, collection_stamps)) =
            try_infer_with_stamps(
                state,
                sql,
                &param_types,
                bound_params,
                &catalog,
                database_id,
                identity.tenant_id,
            )
        {
            if plannable_error.is_some() {
                plannable_error = None;
            }
            (
                true,
                plans,
                result_columns,
                output_schema,
                collection_stamps,
            )
        } else {
            (
                false,
                Vec::new(),
                Vec::new(),
                OutputSchema::default(),
                Vec::new(),
            )
        }
    } else {
        (
            false,
            Vec::new(),
            Vec::new(),
            OutputSchema::default(),
            Vec::new(),
        )
    };

    let (is_dsl, result_columns) = resolve_dsl(
        sql,
        result_columns,
        is_dsl_hint,
        &substitute_placeholders_with_null(sql),
    );

    Ok(AnalyzedStatement {
        param_types,
        result_columns,
        output_schema,
        is_dsl,
        has_live_schema,
        plans,
        collection_stamps,
        plannable_error,
    })
}

async fn authorize_plannable_sql(
    state: &Arc<SharedState>,
    sql: &str,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    client_encoding: &str,
    emitter: &ArcAuditEmitter,
) -> PgWireResult<Result<(), crate::Error>> {
    let (sql_without_on_deny, _) = crate::control::server::session_auth::extract_on_deny(sql);
    let sql_for_planning = substitute_placeholders_with_null(sql_without_on_deny);
    let query_ctx = QueryContext::for_state_with_lease(state);
    query_ctx.set_client_encoding(client_encoding);
    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), database_id)
        .map_err(|e| error_to_pg(&e))?;
    crate::control::security::auth_fence::admit_permission_view(state, identity.tenant_id)
        .await
        .map_err(|e| error_to_pg(&e))?;
    let security = PlanSecurityContext {
        identity,
        auth: scope.auth(),
        rls_store: &state.rls,
        redaction_store: &state.redaction,
        permissions: &state.permissions,
        roles: &state.roles,
        permission_tree: PermissionTreeSource::Live(&state.permission_cache),
    };
    let tasks = match query_ctx
        .plan_sql_with_rls_metadata(PlanSqlWithRlsParams {
            sql: &sql_for_planning,
            tenant_id: identity.tenant_id,
            database_id,
            sec: &security,
        })
        .await
    {
        Ok((tasks, _)) => tasks,
        Err(error) => return Ok(Err(error)),
    };

    let _authorized_tasks =
        authorize_task_set(identity, &tasks, &state.permissions, &state.roles, emitter)
            .map_err(pgwire_authorization_error)?;
    Ok(Ok(()))
}

type InferredPlanMetadata = (
    Vec<nodedb_sql::types::SqlPlan>,
    Vec<ResultColumn>,
    OutputSchema,
    Vec<CollectionStamp>,
);

fn try_infer_with_stamps(
    state: &SharedState,
    sql: &str,
    param_types: &[Option<Type>],
    bound_params: Option<&[nodedb_sql::ParamValue]>,
    catalog: &OriginCatalog,
    database_id: DatabaseId,
    tenant_id: crate::types::TenantId,
) -> Option<InferredPlanMetadata> {
    let (sql_stripped, _) = crate::control::server::session_auth::extract_on_deny(sql);
    let owned_describe;
    let effective_params: &[nodedb_sql::ParamValue] = match bound_params {
        Some(p) if !p.is_empty() || count_placeholders(sql_stripped) == 0 => p,
        _ => {
            owned_describe = describe_params(param_types);
            &owned_describe
        }
    };
    let plans = match nodedb_sql::plan_sql_with_params(sql_stripped, effective_params, catalog) {
        Ok(p) => p,
        Err(_) if bound_params.is_none() => {
            let sql_for_inference = substitute_placeholders_with_null(sql_stripped);
            nodedb_sql::plan_sql(&sql_for_inference, catalog).ok()?
        }
        Err(_) => return None,
    };
    let plans: Vec<_> = plans
        .into_iter()
        .map(crate::control::planner::computed_row_key::rekey_statement_output)
        .collect();
    let returning = returning::resolve_returning_for_plans(&plans);
    let output_schema =
        crate::control::planner::sql_plan_convert::output_schema::build_output_schema(
            &plans,
            catalog,
            database_id,
            returning
                .as_ref()
                .map(|clause| clause.projection.as_slice()),
        )
        .ok()?;
    let stamps = collect_collection_stamps(state, catalog, database_id, tenant_id);
    let result_columns = result_columns_from_schema(&output_schema);
    Some((plans, result_columns, output_schema, stamps))
}

fn collect_collection_stamps(
    state: &SharedState,
    catalog: &OriginCatalog,
    database_id: DatabaseId,
    tenant_id: crate::types::TenantId,
) -> Vec<CollectionStamp> {
    let recorded = catalog.take_recorded_versions();
    let system_catalog = state.credentials.catalog();
    let mut stamps = Vec::new();
    for (id, _) in recorded.iter() {
        if id.kind != DescriptorKind::Collection {
            continue;
        }
        if let Ok(Some(stored)) =
            system_catalog.get_collection(database_id, tenant_id.as_u64(), &id.name)
            && stored.is_active
        {
            stamps.push(CollectionStamp {
                name: stored.name,
                incarnation: stored.incarnation,
                descriptor_version: stored.descriptor_version.max(1),
            });
        }
    }
    stamps
}

fn incarnations_differ(previous: &[CollectionStamp], current: &[CollectionStamp]) -> bool {
    previous.len() != current.len()
        || previous
            .iter()
            .zip(current.iter())
            .any(|(a, b)| a.name != b.name || a.incarnation != b.incarnation)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::response_shape::types::DdlColType;

    fn col(name: &str, ty: DdlColType) -> ResultColumn {
        ResultColumn {
            name: name.to_owned(),
            lookup_key: name.to_owned(),
            ty,
        }
    }

    fn stamp(name: &str, inc: u64, ver: u64) -> CollectionStamp {
        CollectionStamp {
            name: name.to_owned(),
            incarnation: nodedb_types::Hlc::new(inc, 0),
            descriptor_version: ver,
        }
    }

    #[test]
    fn compatibility_detects_ddl_column_type_and_open_star_recreate() {
        let base_closed = ResultSignature {
            columns: vec![col("id", DdlColType::Text), col("n", DdlColType::Int4)],
            is_star: true,
            expanded: true,
            declared_key: Some("id".into()),
            collection_stamps: vec![stamp("st", 10, 1)],
        };
        assert!(check_result_compatibility(&base_closed, &base_closed, false).is_ok());

        let added_col = ResultSignature {
            columns: vec![
                col("id", DdlColType::Text),
                col("n", DdlColType::Int4),
                col("extra", DdlColType::Text),
            ],
            collection_stamps: vec![stamp("st", 10, 2)],
            ..base_closed.clone()
        };
        let err = check_result_compatibility(&base_closed, &added_col, false).unwrap_err();
        assert!(err.to_string().contains("0A000"), "{err}");

        let retyped_col = ResultSignature {
            columns: vec![col("id", DdlColType::Text), col("n", DdlColType::Int8)],
            collection_stamps: vec![stamp("st", 10, 2)],
            ..base_closed.clone()
        };
        let err = check_result_compatibility(&base_closed, &retyped_col, false).unwrap_err();
        assert!(err.to_string().contains("0A000"), "{err}");

        let schemaless_v1 = ResultSignature {
            columns: vec![col("id", DdlColType::Text)],
            is_star: true,
            expanded: false,
            declared_key: Some("id".into()),
            collection_stamps: vec![stamp("rs", 100, 1)],
        };
        let schemaless_recreated = ResultSignature {
            collection_stamps: vec![stamp("rs", 200, 1)],
            ..schemaless_v1.clone()
        };
        let err =
            check_result_compatibility(&schemaless_v1, &schemaless_recreated, true).unwrap_err();
        assert!(err.to_string().contains("0A000"), "{err}");
    }

    #[test]
    fn compatibility_ignores_param_derived_drift_without_ddl() {
        let describe_enc = ResultSignature {
            columns: vec![col("pg_encoding_to_char(NULL)", DdlColType::Text)],
            is_star: false,
            expanded: false,
            declared_key: None,
            collection_stamps: Vec::new(),
        };
        let execute_enc = ResultSignature {
            columns: vec![col("pg_encoding_to_char(6)", DdlColType::Text)],
            ..describe_enc.clone()
        };
        assert!(check_result_compatibility(&describe_enc, &execute_enc, false).is_ok());

        let describe_param = ResultSignature {
            columns: vec![col("$1 + 1", DdlColType::Text)],
            is_star: false,
            expanded: false,
            declared_key: None,
            collection_stamps: vec![stamp("st", 10, 1)],
        };
        let execute_param = ResultSignature {
            columns: vec![col("2147483647 + 1", DdlColType::Int8)],
            ..describe_param.clone()
        };
        assert!(check_result_compatibility(&describe_param, &execute_param, false).is_ok());
    }

    #[test]
    fn analysis_error_reporting_follows_parse_refusal_rules() {
        let missing_tbl = crate::Error::CollectionNotFound {
            tenant_id: crate::types::TenantId::new(1),
            collection: "st".into(),
        };
        assert!(should_report_analysis_error(
            &missing_tbl,
            "SELECT * FROM st WHERE id = $1",
            false
        ));
        assert!(!should_report_analysis_error(
            &missing_tbl,
            "SHOW COLLECTIONS",
            true
        ));
    }
}
