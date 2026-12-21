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
        let sql = format!("CREATE CONTINUOUS AGGREGATE m1 ON metrics BUCKET '1h' AGGREGATE {agg}");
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
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("cagg-create.wal")).expect("wal"));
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
