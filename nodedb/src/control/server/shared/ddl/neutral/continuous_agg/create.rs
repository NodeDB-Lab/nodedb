// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE CONTINUOUS AGGREGATE` handler.
//!
//! The aggregate is a read-only relation of its own: `SELECT * FROM <name>`
//! reads its finalized buckets. Collections and continuous aggregates share
//! one relation namespace, so a name a collection or a catalog table holds
//! is refused with `42P07`.
//!
//! The aggregate's rows are system-derived from every row of its source.
//! A creator who reads the source through a read policy would expose the
//! hidden rows in aggregate, so a source with a read policy takes a creator
//! the policy does not bind: a superuser, a tenant admin, or the source's
//! owner. Anyone else gets `42501`.

use nodedb_types::DatabaseId;

use crate::control::security::catalog::{StoredCollection, StoredContinuousAggregate};
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;
use crate::engine::timeseries::continuous_agg::{AggFunction, ContinuousAggregateDef};

use super::super::super::catalog::propose_and_apply_async;
use super::super::super::result::{DdlError, DdlResult};
use super::super::read_gate::CollectionReadGate;
use super::parse::{extract_with_options, parse_create_sql};

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Parsed `CREATE CONTINUOUS AGGREGATE` request.
///
/// Syntax:
/// ```text
/// CREATE CONTINUOUS AGGREGATE <name> ON <source> BUCKET '<interval>'
///   AGGREGATE <func>(col) [AS alias], ...
///   [GROUP BY col, ...]
///   [WITH (refresh_policy = 'on_flush', retention = '7d')]
/// ```
///
/// `aggregate_exprs_raw` is the raw text after the AGGREGATE keyword.
/// `with_clause_raw` is the raw inner text of the trailing WITH(...), or empty.
#[derive(Clone, Copy)]
pub struct CreateContinuousAggregateRequest<'a> {
    pub name: &'a str,
    pub source: &'a str,
    pub bucket_raw: &'a str,
    pub aggregate_exprs_raw: &'a str,
    pub group_by: &'a [String],
    pub with_clause_raw: &'a str,
    /// Session database the continuous aggregate is created in. Scopes
    /// catalog lookups and Data-Plane dispatch routing.
    pub database_id: DatabaseId,
}

/// Handle `CREATE CONTINUOUS AGGREGATE`.
pub async fn create_continuous_aggregate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &CreateContinuousAggregateRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateContinuousAggregateRequest {
        name,
        source,
        bucket_raw,
        aggregate_exprs_raw,
        group_by,
        with_clause_raw,
        database_id,
    } = *req;
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "continuous aggregates",
    )?;
    // Reconstruct minimal SQL for parse_create_sql reuse.
    // This avoids duplicating the complex AggregateExpr parsing logic.
    let reconstructed = format!(
        "CREATE CONTINUOUS AGGREGATE {name} ON {source} BUCKET '{bucket_raw}' AGGREGATE {aggregate_exprs_raw}"
    );
    let def_from_parts = parse_create_sql(&reconstructed)?;

    // Apply group_by and with_clause_raw overrides.
    let (refresh_policy, retention_period_ms) = if with_clause_raw.is_empty() {
        (
            def_from_parts.refresh_policy,
            def_from_parts.retention_period_ms,
        )
    } else {
        let fake_with_sql = format!("dummy WITH ({with_clause_raw})");
        let (rp, ret) = extract_with_options(&fake_with_sql.to_uppercase(), &fake_with_sql)?;
        (rp, ret)
    };

    let mut def = ContinuousAggregateDef {
        database_id: database_id.as_u64(),
        name: def_from_parts.name,
        source: def_from_parts.source,
        bucket_interval: def_from_parts.bucket_interval,
        bucket_interval_ms: def_from_parts.bucket_interval_ms,
        group_by: group_by.to_vec(),
        aggregates: def_from_parts.aggregates,
        refresh_policy,
        retention_period_ms,
        stale: false,
        incarnation: state.hlc_clock.now(),
    };

    crate::control::relation_name::check_relation_name("continuous aggregate", &def.name)?;
    crate::control::catalog_entry::collection_limits::check_collection_name(&def.name)?;

    // Validate source collection exists and is timeseries.
    let tenant_id = identity.tenant_id;
    let source_coll = {
        let catalog = state.credentials.catalog();
        let source_coll = match catalog.get_collection(database_id, tenant_id.as_u64(), &def.source)
        {
            Ok(Some(coll)) if coll.is_active && coll.collection_type.is_timeseries() => coll,
            Ok(Some(coll)) if coll.is_active => {
                return Err(err(
                    "42809",
                    format!("'{}' is not a timeseries collection", def.source),
                ));
            }
            _ => {
                return Err(err(
                    "42P01",
                    format!("collection '{}' does not exist", def.source),
                ));
            }
        };

        if let Ok(Some(_)) =
            catalog.get_continuous_aggregate(database_id.as_u64(), tenant_id.as_u64(), &def.name)
        {
            return Err(err(
                "42P07",
                format!("continuous aggregate '{}' already exists", def.name),
            ));
        }
        // A dropped collection keeps its name until it is purged, so UNDROP
        // never meets an aggregate in its place.
        if let Ok(Some(_)) = catalog.get_collection(database_id, tenant_id.as_u64(), &def.name) {
            return Err(err(
                "42P07",
                format!("relation '{}' already exists as a collection", def.name),
            ));
        }
        if crate::control::server::pgwire::catalog::schema::catalog_collection_info(&def.name)
            .is_some()
        {
            return Err(err(
                "42P07",
                format!("relation '{}' is a system catalog table", def.name),
            ));
        }
        source_coll
    };
    authorize_source(state, identity, database_id, &def.source)?;
    validate_and_normalize_source_columns(&source_coll, &mut def)?;
    let qualified_source = nodedb_types::QualifiedCollection::new(database_id, &def.source);
    crate::control::planner::redaction_refusal::refuse_redacted_aggregate_columns(
        &state.redaction,
        tenant_id.as_u64(),
        qualified_source.as_str(),
        &def.group_by,
        &def.aggregates,
    )
    .map_err(|e| DdlError::from_error(&e))?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    // Serialize the runtime def into the catalog row. Stored opaquely
    // so the on-disk format does not depend on Data Plane tuning
    // fields — the def is decoded on register dispatch in
    // `post_apply::async_dispatch::continuous_aggregate::put_async`.
    let def_bytes = zerompk::to_msgpack_vec(&def)
        .map_err(|e| DdlError::internal(format!("serialize continuous aggregate def: {e}")))?;

    let stored = StoredContinuousAggregate {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: def.name.clone(),
        source: def.source.clone(),
        def_bytes,
        owner: identity.username.clone(),
        created_at: now,
        // Stamped by the metadata applier at commit time.
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    let entry =
        crate::control::catalog_entry::CatalogEntry::PutContinuousAggregate(Box::new(stored));
    propose_and_apply_async(state, &entry).await?;

    tracing::info!(
        name = def.name,
        source = def.source,
        interval = def.bucket_interval,
        tenant = tenant_id.as_u64(),
        "continuous aggregate created"
    );

    Ok(vec![DdlResult::Status {
        command: "CREATE CONTINUOUS AGGREGATE".to_string(),
        rows_affected: None,
    }])
}

/// `identity` reads `source`, and no read policy on `source` binds it.
fn authorize_source(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    source: &str,
) -> Result<(), DdlError> {
    CollectionReadGate::for_request(state, identity, database_id)?.authorize(source)?;
    let qualified = nodedb_types::QualifiedCollection::new(database_id, source);
    if state
        .rls
        .read_policies(identity.tenant_id.as_u64(), qualified.as_str())
        .is_empty()
    {
        return Ok(());
    }
    let is_owner = state
        .permissions
        .get_owner(
            crate::control::security::catalog::auth_types::object_type::COLLECTION,
            database_id.as_u64(),
            identity.tenant_id,
            source,
        )
        .is_some_and(|owner| owner == identity.username);
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) || is_owner {
        return Ok(());
    }
    Err(err(
        "42501",
        format!(
            "permission denied to create a continuous aggregate on '{source}': its read policy \
             binds you, and the aggregate would expose the rows it hides"
        ),
    ))
}

/// Check that every GROUP BY and non-wildcard aggregate column exists on `source`,
/// normalizing each column name to the declared spelling.
fn validate_and_normalize_source_columns(
    source: &StoredCollection,
    def: &mut ContinuousAggregateDef,
) -> Result<(), DdlError> {
    if source.fields.is_empty() {
        return Ok(());
    }
    let resolve = |col: &str| -> Option<String> {
        source
            .fields
            .iter()
            .find(|(declared, _)| declared.eq_ignore_ascii_case(col))
            .map(|(declared, _)| declared.clone())
    };
    for col in &mut def.group_by {
        let Some(canonical) = resolve(col) else {
            return Err(err(
                "42703",
                format!("column '{col}' does not exist on '{}'", source.name),
            ));
        };
        *col = canonical;
    }
    for agg in &mut def.aggregates {
        if agg.source_column == "*" {
            if !matches!(agg.function, AggFunction::Count) {
                return Err(err(
                    "42601",
                    format!("{}() cannot take '*'", agg.function.as_str()),
                ));
            }
            continue;
        }
        let Some(canonical) = resolve(&agg.source_column) else {
            return Err(err(
                "42703",
                format!(
                    "column '{}' does not exist on '{}'",
                    agg.source_column, source.name
                ),
            ));
        };
        agg.source_column = canonical;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::parse::parse_create_sql;
    use super::validate_and_normalize_source_columns;
    use crate::control::security::catalog::StoredCollection;
    use crate::engine::timeseries::continuous_agg::{AggFunction, RefreshPolicy};

    #[test]
    fn parse_create_basic() {
        let sql = "CREATE CONTINUOUS AGGREGATE metrics_1m ON metrics \
                    BUCKET '1m' \
                    AGGREGATE sum(value) AS value_sum, count(*) AS row_count";
        let def = parse_create_sql(sql).expect("parse_create_sql failed");
        assert_eq!(def.name, "metrics_1m");
        assert_eq!(def.source, "metrics");
        assert_eq!(def.bucket_interval, "1m");
        assert_eq!(def.bucket_interval_ms, 60_000);
        assert_eq!(def.aggregates.len(), 2);
        assert_eq!(def.aggregates[0].output_column, "value_sum");
        assert_eq!(def.aggregates[1].output_column, "row_count");
        assert!(matches!(def.aggregates[0].function, AggFunction::Sum));
        assert!(matches!(def.aggregates[1].function, AggFunction::Count));
    }

    #[test]
    fn parse_create_with_group_by_and_options() {
        let sql = "CREATE CONTINUOUS AGGREGATE cpu_5m ON cpu_metrics \
                    BUCKET '5m' \
                    AGGREGATE avg(cpu) AS cpu_avg, max(cpu) AS cpu_max \
                    GROUP BY host, region \
                    WITH (refresh_policy = 'on_flush', retention = '7d')";
        let def = parse_create_sql(sql).unwrap();
        assert_eq!(def.name, "cpu_5m");
        assert_eq!(def.source, "cpu_metrics");
        assert_eq!(def.bucket_interval_ms, 300_000);
        assert_eq!(def.group_by, vec!["host", "region"]);
        assert_eq!(def.refresh_policy, RefreshPolicy::OnFlush);
        assert_eq!(def.retention_period_ms, 604_800_000); // 7d
    }

    #[test]
    fn parse_create_auto_alias() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics \
                    BUCKET '1h' \
                    AGGREGATE min(value), max(value)";
        let def = parse_create_sql(sql).unwrap();
        assert_eq!(def.aggregates[0].output_column, "min_value");
        assert_eq!(def.aggregates[1].output_column, "max_value");
    }

    #[test]
    fn parse_create_manual_refresh() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics \
                    BUCKET '1d' \
                    AGGREGATE sum(val) \
                    WITH (refresh_policy = 'manual')";
        let def = parse_create_sql(sql).unwrap();
        assert_eq!(def.refresh_policy, RefreshPolicy::Manual);
    }

    #[test]
    fn parse_create_periodic_refresh() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics \
                    BUCKET '1h' \
                    AGGREGATE count(*) \
                    WITH (refresh = '5m')";
        let def = parse_create_sql(sql).unwrap();
        assert_eq!(def.refresh_policy, RefreshPolicy::Periodic(300_000));
    }

    #[test]
    fn parse_create_refresh_interval_is_periodic() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics \
                    BUCKET '1h' \
                    AGGREGATE count(*) \
                    WITH (refresh_interval = '1m')";
        let def = parse_create_sql(sql).unwrap();
        assert_eq!(def.refresh_policy, RefreshPolicy::Periodic(60_000));
    }

    #[test]
    fn parse_unknown_option_is_refused() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics \
                    BUCKET '1h' \
                    AGGREGATE count(*) \
                    WITH (refresh_intreval = '1m')";
        assert!(parse_create_sql(sql).is_err());
    }

    #[test]
    fn parse_bad_interval_is_refused() {
        for with in ["refresh_policy = 'sometimes'", "retention = 'forever'"] {
            let sql = format!(
                "CREATE CONTINUOUS AGGREGATE m1 ON metrics BUCKET '1h' \
                 AGGREGATE count(*) WITH ({with})"
            );
            assert!(parse_create_sql(&sql).is_err(), "{with}");
        }
    }

    #[test]
    fn parse_sketch_aggregates_with_numeric_arguments() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics BUCKET '1h' \
                    AGGREGATE ts_percentile(cpu, 0.99) AS p99, approx_topk(host, 5), \
                    approx_count_distinct(host) AS hosts";
        let def = parse_create_sql(sql).unwrap();
        assert_eq!(def.aggregates.len(), 3);
        assert_eq!(def.aggregates[0].function, AggFunction::Percentile(0.99));
        assert_eq!(def.aggregates[0].output_column, "p99");
        assert_eq!(def.aggregates[1].function, AggFunction::TopK(5));
        assert_eq!(def.aggregates[2].function, AggFunction::CountDistinct);
    }

    #[test]
    fn parse_aggregate_arity_and_range_are_checked() {
        for agg in [
            "sum(a, 1)",
            "percentile(cpu)",
            "percentile(cpu, 2.0)",
            "topk(host, 0)",
        ] {
            let sql =
                format!("CREATE CONTINUOUS AGGREGATE m1 ON metrics BUCKET '1h' AGGREGATE {agg}");
            assert!(parse_create_sql(&sql).is_err(), "{agg}");
        }
    }

    #[test]
    fn parse_missing_bucket_errors() {
        let sql = "CREATE CONTINUOUS AGGREGATE m1 ON metrics AGGREGATE sum(val)";
        assert!(parse_create_sql(sql).is_err());
    }

    #[test]
    fn unknown_group_by_or_aggregate_column_is_rejected() {
        let mut source = StoredCollection::new(1, "metrics", "owner");
        source.fields = vec![
            ("ts".into(), "BIGINT".into()),
            ("host".into(), "TEXT".into()),
            ("cpu_usage".into(), "FLOAT".into()),
        ];

        let mut bad_agg = parse_create_sql(
            "CREATE CONTINUOUS AGGREGATE m1 ON metrics BUCKET '1m' AGGREGATE sum(cpu_usge)",
        )
        .unwrap();
        assert_eq!(
            validate_and_normalize_source_columns(&source, &mut bad_agg)
                .unwrap_err()
                .sqlstate,
            "42703"
        );

        let mut bad_gb = parse_create_sql(
            "CREATE CONTINUOUS AGGREGATE m2 ON metrics BUCKET '1m' AGGREGATE count(*) GROUP BY hst",
        )
        .unwrap();
        assert_eq!(
            validate_and_normalize_source_columns(&source, &mut bad_gb)
                .unwrap_err()
                .sqlstate,
            "42703"
        );

        let mut valid = parse_create_sql(
            "CREATE CONTINUOUS AGGREGATE m3 ON metrics BUCKET '1m' AGGREGATE sum(CPU_USAGE), count(*) GROUP BY HOST",
        )
        .unwrap();
        validate_and_normalize_source_columns(&source, &mut valid).unwrap();
        assert_eq!(valid.aggregates[0].source_column, "cpu_usage");
        assert_eq!(valid.group_by, vec!["host".to_string()]);
    }
}
