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

use crate::control::security::catalog::StoredContinuousAggregate;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::state::SharedState;
use crate::engine::timeseries::continuous_agg::ContinuousAggregateDef;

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
    pub if_not_exists: bool,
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
        if_not_exists,
        database_id,
    } = *req;
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "continuous aggregates",
    )?;
    if if_not_exists
        && state
            .credentials
            .catalog()
            .get_continuous_aggregate(database_id.as_u64(), identity.tenant_id.as_u64(), name)
            .map_err(|e| DdlError::from_error(&e))?
            .is_some()
    {
        return Ok(vec![DdlResult::Status {
            command: "CREATE CONTINUOUS AGGREGATE".to_string(),
            rows_affected: None,
        }]);
    }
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

    let def = ContinuousAggregateDef {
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
        let coll = match catalog.get_collection(database_id, tenant_id.as_u64(), &def.source) {
            Ok(Some(coll)) if coll.collection_type.is_timeseries() => coll,
            Ok(Some(_)) => {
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
            if if_not_exists {
                return Ok(vec![DdlResult::Status {
                    command: "CREATE CONTINUOUS AGGREGATE".to_string(),
                    rows_affected: None,
                }]);
            }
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
        if catalog
            .get_array_in_database(tenant_id, database_id, &def.name)
            .map_err(|error| DdlError::from_error(&error))?
            .is_some()
        {
            return Err(err(
                "42P07",
                format!("relation '{}' already exists as an array", def.name),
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
        coll
    };
    authorize_source(state, identity, database_id, &def.source)?;
    let qualified_source = nodedb_types::QualifiedCollection::new(database_id, &def.source);
    crate::control::planner::redaction_refusal::refuse_redacted_aggregate_columns(
        &state.redaction,
        tenant_id.as_u64(),
        qualified_source.as_str(),
        &def.group_by,
        &def.aggregates,
    )
    .map_err(|e| DdlError::from_error(&e))?;
    validate_source_columns(&source_coll, &def)?;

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

fn validate_source_columns(
    coll: &crate::control::security::catalog::StoredCollection,
    def: &ContinuousAggregateDef,
) -> Result<(), DdlError> {
    use crate::engine::timeseries::continuous_agg::AggFunction;

    for col in &def.group_by {
        if lookup_source_column_type(coll, col).is_none() {
            return Err(err(
                "42703",
                format!("GROUP BY column '{col}' does not exist on '{}'", def.source),
            ));
        }
    }

    for agg in &def.aggregates {
        if agg.source_column == "*" {
            if agg.function == AggFunction::Count {
                continue;
            }
            return Err(err(
                "42601",
                format!(
                    "{}(*) is not supported; specify a column name",
                    agg.function.as_str()
                ),
            ));
        }

        let Some(column_type) = lookup_source_column_type(coll, &agg.source_column) else {
            return Err(err(
                "42703",
                format!(
                    "column '{}' does not exist on '{}'",
                    agg.source_column, def.source
                ),
            ));
        };

        if matches!(
            agg.function,
            AggFunction::Sum | AggFunction::Avg | AggFunction::Percentile(_)
        ) && !is_numeric_aggregate_input(column_type)
        {
            return Err(err(
                "42804",
                format!(
                    "{}({}) requires a numeric column, got {}",
                    agg.function.as_str(),
                    agg.source_column,
                    column_type
                ),
            ));
        }
    }

    Ok(())
}

fn lookup_source_column_type(
    coll: &crate::control::security::catalog::StoredCollection,
    name: &str,
) -> Option<nodedb_types::columnar::ColumnType> {
    use nodedb_types::columnar::ColumnType;

    let field_match = coll.fields.iter().find(|(col, _)| col == name).or_else(|| {
        coll.fields
            .iter()
            .find(|(col, _)| col.eq_ignore_ascii_case(name))
    });
    if let Some((_, type_str)) = field_match {
        // Timeseries stores custom/SYMBOL/TEXT types as string-like columns,
        // never as numeric accumulators.
        return Some(ColumnType::from_declared_type(type_str).unwrap_or(ColumnType::String));
    }

    coll.added_columns
        .iter()
        .find(|c| c.name == name)
        .or_else(|| {
            coll.added_columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
        })
        .map(|c| c.column_type)
}

fn is_numeric_aggregate_input(column_type: nodedb_types::columnar::ColumnType) -> bool {
    matches!(
        column_type,
        nodedb_types::columnar::ColumnType::Int64
            | nodedb_types::columnar::ColumnType::Float64
            | nodedb_types::columnar::ColumnType::Decimal(_)
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::super::parse::parse_create_sql;
    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};
    use crate::control::security::rls::{PolicyType, RlsPolicy};
    use crate::engine::timeseries::continuous_agg::{AggFunction, RefreshPolicy};
    use crate::wal::WalManager;
    use nodedb_types::columnar::{ColumnDef, ColumnType};
    use nodedb_types::{CollectionType, QualifiedCollection, TenantId};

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

    fn ts_source(name: &str) -> StoredCollection {
        let mut coll = StoredCollection::stamped_for_test(1, name, "owner");
        coll.collection_type = CollectionType::timeseries("ts", "1h");
        coll.fields = vec![
            ("ts".into(), "TIMESTAMP TIME_KEY".into()),
            ("host".into(), "TEXT".into()),
            ("sym".into(), "SYMBOL".into()),
            ("active".into(), "BOOL".into()),
            ("trace".into(), "UUID".into()),
            ("cpu".into(), "FLOAT".into()),
            ("count_i".into(), "INT".into()),
            ("cost".into(), "DECIMAL(10, 2)".into()),
            ("ssn".into(), "TEXT".into()),
            ("salary".into(), "DOUBLE".into()),
        ];
        coll.added_columns = vec![ColumnDef::nullable("region", ColumnType::String)];
        coll
    }

    #[test]
    fn source_schema_validation_accepts_valid_and_rejects_bad_columns_and_types() {
        let coll = ts_source("metrics");

        let valid = parse_create_sql(
            "CREATE CONTINUOUS AGGREGATE ok_view ON metrics BUCKET '1m' \
             AGGREGATE COUNT(*), COUNT(host), count_distinct(host) AS hosts, \
             approx_count_distinct(sym) AS syms, count_distinct(active) AS bools, \
             count_distinct(trace) AS traces, SUM(cpu), AVG(count_i), \
             ts_percentile(cost, 0.95), MIN(host), MAX(trace), FIRST(active), LAST(sym), \
             approx_topk(region, 5) GROUP BY host, sym, region",
        )
        .unwrap();
        assert!(validate_source_columns(&coll, &valid).is_ok());

        for bad_agg in [
            "AGGREGATE SUM(missing_col)",
            "AGGREGATE COUNT(missing_col)",
            "AGGREGATE count_distinct(missing_col)",
        ] {
            let sql = format!("CREATE CONTINUOUS AGGREGATE v ON metrics BUCKET '1m' {bad_agg}");
            let def = parse_create_sql(&sql).unwrap();
            let err = validate_source_columns(&coll, &def).unwrap_err();
            assert_eq!(err.sqlstate, "42703", "{bad_agg}: {err:?}");
        }

        let bad_gb = parse_create_sql(
            "CREATE CONTINUOUS AGGREGATE v ON metrics BUCKET '1m' \
             AGGREGATE COUNT(*) GROUP BY nonexistent_group",
        )
        .unwrap();
        assert_eq!(
            validate_source_columns(&coll, &bad_gb)
                .unwrap_err()
                .sqlstate,
            "42703"
        );

        for bad_wild in [
            "AGGREGATE SUM(*)",
            "AGGREGATE AVG(*)",
            "AGGREGATE count_distinct(*)",
            "AGGREGATE ts_percentile(*, 0.5)",
        ] {
            let sql = format!("CREATE CONTINUOUS AGGREGATE v ON metrics BUCKET '1m' {bad_wild}");
            let def = parse_create_sql(&sql).unwrap();
            let err = validate_source_columns(&coll, &def).unwrap_err();
            assert_eq!(err.sqlstate, "42601", "{bad_wild}: {err:?}");
        }

        for non_numeric in [
            "AGGREGATE SUM(host)",
            "AGGREGATE AVG(sym)",
            "AGGREGATE SUM(active)",
            "AGGREGATE AVG(trace)",
            "AGGREGATE ts_percentile(host, 0.9)",
            "AGGREGATE SUM(ts)",
        ] {
            let sql = format!("CREATE CONTINUOUS AGGREGATE v ON metrics BUCKET '1m' {non_numeric}");
            let def = parse_create_sql(&sql).unwrap();
            let err = validate_source_columns(&coll, &def).unwrap_err();
            assert_eq!(err.sqlstate, "42804", "{non_numeric}: {err:?}");
        }
    }

    #[tokio::test]
    async fn create_preserves_security_checks_before_source_schema_checks() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("cagg-create.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");

        let tenant = TenantId::new(1);
        let coll = ts_source("metrics");
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &coll)
            .expect("put collection");

        // 1. Caller without collection READ permission gets 42501 even with nonexistent column.
        let blind = AuthenticatedIdentity::new_regular(
            10,
            "blind",
            tenant,
            AuthMethod::Trust,
            vec![Role::Custom("blind_role".into())],
            None,
            DatabaseSet::All,
        );
        let err = create_continuous_aggregate(
            &state,
            &blind,
            &CreateContinuousAggregateRequest {
                name: "v1",
                source: "metrics",
                bucket_raw: "1m",
                aggregate_exprs_raw: "SUM(no_such_col)",
                group_by: &[],
                with_clause_raw: "",
                database_id: DatabaseId::DEFAULT,
                if_not_exists: false,
            },
        )
        .await
        .expect_err("missing READ must refuse");
        assert_eq!(err.sqlstate, "42501");

        // 2. Non-owner bound by RLS read policy gets 42501 before column checks.
        let qualified = QualifiedCollection::new(DatabaseId::DEFAULT, "metrics");
        state
            .rls
            .create_policy(RlsPolicy {
                name: "metrics_read".into(),
                collection: qualified.as_str().to_string(),
                display_collection: "metrics".into(),
                tenant_id: tenant.as_u64(),
                policy_type: PolicyType::Read,
                compiled_predicate: Some(RlsPredicate::Compare {
                    field: "host".into(),
                    op: CompareOp::Eq,
                    value: PredicateValue::AuthRef("username".into()),
                }),
                mode: Default::default(),
                on_deny: Default::default(),
                enabled: true,
                created_by: "owner".into(),
                created_at: 0,
            })
            .expect("rls policy");
        let reader = AuthenticatedIdentity::new_regular(
            11,
            "reader",
            tenant,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            None,
            DatabaseSet::All,
        );
        let err = create_continuous_aggregate(
            &state,
            &reader,
            &CreateContinuousAggregateRequest {
                name: "v2",
                source: "metrics",
                bucket_raw: "1m",
                aggregate_exprs_raw: "SUM(no_such_col)",
                group_by: &[],
                with_clause_raw: "",
                database_id: DatabaseId::DEFAULT,
                if_not_exists: false,
            },
        )
        .await
        .expect_err("RLS policy must bind non-owner");
        assert_eq!(err.sqlstate, "42501");

        state
            .rls
            .drop_policy(tenant.as_u64(), qualified.as_str(), "metrics_read");

        // 3. Redacted column stays 42501 ahead of schema validation.
        state.redaction.create_policy(RedactionPolicy {
            name: "mask_ssn".into(),
            tenant_id: tenant.as_u64(),
            collection: qualified.as_str().to_string(),
            display_collection: "metrics".into(),
            for_role: "readwrite".into(),
            rules: vec![RedactionRule {
                field: "ssn".into(),
                mode: RedactionMode::Mask("***".into()),
            }],
        });
        let err = create_continuous_aggregate(
            &state,
            &reader,
            &CreateContinuousAggregateRequest {
                name: "v3",
                source: "metrics",
                bucket_raw: "1m",
                aggregate_exprs_raw: "count_distinct(ssn)",
                group_by: &[],
                with_clause_raw: "",
                database_id: DatabaseId::DEFAULT,
                if_not_exists: false,
            },
        )
        .await
        .expect_err("redacted column must be refused");
        assert_eq!(err.sqlstate, "42501");

        // 4. Authorized caller without RLS/redaction hits schema column & type checks.
        let err = create_continuous_aggregate(
            &state,
            &reader,
            &CreateContinuousAggregateRequest {
                name: "v4",
                source: "metrics",
                bucket_raw: "1m",
                aggregate_exprs_raw: "SUM(host)",
                group_by: &[],
                with_clause_raw: "",
                database_id: DatabaseId::DEFAULT,
                if_not_exists: false,
            },
        )
        .await
        .expect_err("SUM(TEXT) must fail 42804");
        assert_eq!(err.sqlstate, "42804");

        let err = create_continuous_aggregate(
            &state,
            &reader,
            &CreateContinuousAggregateRequest {
                name: "v5",
                source: "metrics",
                bucket_raw: "1m",
                aggregate_exprs_raw: "COUNT(*)",
                group_by: &[String::from("missing_gb")],
                with_clause_raw: "",
                database_id: DatabaseId::DEFAULT,
                if_not_exists: false,
            },
        )
        .await
        .expect_err("missing GROUP BY must fail 42703");
        assert_eq!(err.sqlstate, "42703");
    }
}
