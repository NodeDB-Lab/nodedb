// SPDX-License-Identifier: Apache-2.0

use crate::error::SqlError;
use crate::functions::registry::FunctionRegistry;
use crate::parser::preprocess::pipeline::preprocess;
use crate::parser::statement::parse_sql;
use crate::planner::aggregate_clauses::plan_aggregate_clauses;
use crate::planner::select::plan_query;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::temporal::{TemporalScope, ValidTime};
use crate::types::{
    AggOutputSlot, CollectionInfo, ColumnInfo, EngineType, Projection, SortKey, SqlCatalog,
    SqlCatalogError, SqlDataType, SqlExpr, SqlPlan,
};
use nodedb_types::SystemTimeScope;
use nodedb_types::columnar::schema::TS_AUDIT_COLUMNS;
use sqlparser::ast::{self, Statement};

struct PkCatalog;

impl SqlCatalog for PkCatalog {
    fn get_collection(
        &self,
        _: nodedb_types::DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        let info = match name {
            "users" | "users_bt" => Some(strict_table(
                name,
                EngineType::DocumentStrict,
                &[
                    ("id", SqlDataType::String, true),
                    ("name", SqlDataType::String, false),
                    ("email", SqlDataType::String, false),
                    ("score", SqlDataType::Int64, false),
                ],
                name == "users_bt",
            )),
            "items" => Some(strict_table(
                "items",
                EngineType::Columnar,
                &[
                    ("sku", SqlDataType::String, true),
                    ("label", SqlDataType::String, false),
                    ("price", SqlDataType::Int64, false),
                ],
                false,
            )),
            "metrics" => Some(strict_table(
                "metrics",
                EngineType::Columnar,
                &[
                    ("region", SqlDataType::String, true),
                    ("id", SqlDataType::Int64, true),
                    ("label", SqlDataType::String, false),
                    ("val", SqlDataType::Int64, false),
                ],
                false,
            )),
            "docs_pk" => Some(strict_table(
                "docs_pk",
                EngineType::DocumentSchemaless,
                &[("id", SqlDataType::String, true)],
                false,
            )),
            "orders" => Some(strict_table(
                "orders",
                EngineType::DocumentStrict,
                &[
                    ("id", SqlDataType::String, true),
                    ("user_id", SqlDataType::String, false),
                    ("cat", SqlDataType::String, false),
                    ("amount", SqlDataType::Int64, false),
                ],
                false,
            )),
            "logs" => Some(strict_table(
                "logs",
                EngineType::DocumentStrict,
                &[
                    ("id", SqlDataType::String, true),
                    ("uname", SqlDataType::String, false),
                    ("cat", SqlDataType::String, false),
                    ("val", SqlDataType::Int64, false),
                ],
                false,
            )),
            _ => None,
        };
        Ok(info)
    }
}

fn col(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
    ColumnInfo {
        name: name.into(),
        data_type,
        nullable: !is_primary_key,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

fn strict_table(
    name: &str,
    engine: EngineType,
    cols: &[(&str, SqlDataType, bool)],
    bitemporal: bool,
) -> CollectionInfo {
    let mut columns: Vec<ColumnInfo> = if bitemporal {
        TS_AUDIT_COLUMNS
            .iter()
            .map(|a| col(a, SqlDataType::String, false))
            .collect()
    } else {
        Vec::new()
    };
    columns.extend(cols.iter().map(|(n, dt, pk)| col(n, dt.clone(), *pk)));
    CollectionInfo {
        name: name.into(),
        engine,
        columns,
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(engine),
        text_indexes: None,
        vector_indexes: None,
    }
}

fn parse_select_query(sql: &str) -> (ast::Query, TemporalScope) {
    let (preprocessed, temporal) = match preprocess(sql).expect("preprocess") {
        Some(p) => (p.sql, p.temporal),
        None => (sql.to_string(), TemporalScope::default()),
    };
    let stmts = parse_sql(&preprocessed).expect("parse");
    let Statement::Query(query) = stmts.into_iter().next().expect("stmt") else {
        panic!("expected query: {sql}");
    };
    (*query, temporal)
}

fn try_plan(sql: &str) -> crate::error::Result<SqlPlan> {
    let (query, temporal) = parse_select_query(sql);
    plan_query(&query, &PkCatalog, &FunctionRegistry::new(), temporal)
}

fn plan(sql: &str) -> SqlPlan {
    try_plan(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

fn assert_ungrouped(sql: &str) {
    let res = try_plan(sql);
    assert!(
        matches!(res, Err(SqlError::UngroupedColumn { .. })),
        "{sql}: expected UngroupedColumn (42803), got {res:?}"
    );
}

#[test]
fn single_table_pk_dep_in_select_having_and_order_by() {
    let SqlPlan::Aggregate {
        group_by,
        output_order,
        group_by_aliases,
        having,
        sort_keys,
        ..
    } = plan("SELECT id, name, COUNT(*) FROM users GROUP BY id HAVING email <> '' ORDER BY score")
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 4);
    assert_eq!(
        output_order,
        vec![
            AggOutputSlot::GroupKey(0),
            AggOutputSlot::GroupKey(1),
            AggOutputSlot::Aggregate(0),
        ],
        "HAVING and ORDER BY columns must stay hidden from SELECT output"
    );
    assert_eq!(group_by_aliases, vec![None, None, None, None]);
    let having_debug = format!("{having:?}");
    assert!(having_debug.contains("\"email\""), "{having_debug}");
    assert!(
        matches!(
            sort_keys.as_slice(),
            [SortKey { expr: SqlExpr::Column { table: None, name }, .. }] if name == "score"
        ),
        "{sort_keys:?}"
    );
}

#[test]
fn single_table_non_id_columnar_pk_and_schemaless_pk() {
    let SqlPlan::Aggregate {
        group_by,
        output_order,
        ..
    } = plan("SELECT sku, label, COUNT(*) FROM items GROUP BY sku ORDER BY price")
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 3);
    assert_eq!(output_order.len(), 3);

    let SqlPlan::Subquery { input, .. } =
        plan("SELECT id, extra_note, current_timestamp, COUNT(*) FROM docs_pk GROUP BY id")
    else {
        panic!("expected Subquery wrapping Aggregate");
    };
    let SqlPlan::Aggregate { group_by, .. } = input.as_ref() else {
        panic!("expected inner Aggregate");
    };
    assert_eq!(
        group_by.len(),
        2,
        "extra_note added, zero-arg current_timestamp not added"
    );

    let SqlPlan::Aggregate { group_by, .. } =
        plan(r#"SELECT id, "current_timestamp", COUNT(*) FROM docs_pk GROUP BY id"#)
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(
        group_by.len(),
        2,
        "quoted \"current_timestamp\" is a column and must be added to GROUP BY"
    );
}

#[test]
fn join_pk_dep_supports_select_computed_having_and_order_by() {
    let SqlPlan::Aggregate {
        group_by,
        output_order,
        having,
        sort_keys,
        ..
    } = plan(
        "SELECT u.id, u.name, COUNT(o.id) FROM users u JOIN orders o ON u.id = o.user_id \
         GROUP BY u.id HAVING u.email <> '' ORDER BY u.score",
    )
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 4);
    assert_eq!(
        output_order,
        vec![
            AggOutputSlot::GroupKey(0),
            AggOutputSlot::GroupKey(1),
            AggOutputSlot::Aggregate(0),
        ]
    );
    let having_debug = format!("{having:?}");
    assert!(
        having_debug.contains("\"email\"") && !having_debug.contains("Some(\"u\")"),
        "{having_debug}"
    );
    assert!(
        matches!(
            sort_keys.as_slice(),
            [SortKey { expr: SqlExpr::Column { table: None, name }, .. }] if name == "score"
        ),
        "{sort_keys:?}"
    );

    // Expression wrapping PK-dependent column in SELECT (`UPPER(u.name)`).
    let SqlPlan::Subquery {
        input, projection, ..
    } = plan(
        "SELECT u.id, UPPER(u.name) AS uname, COUNT(o.id) FROM users u \
         JOIN orders o ON u.id = o.user_id GROUP BY u.id",
    )
    else {
        panic!("expected Subquery wrapping Aggregate");
    };
    let SqlPlan::Aggregate {
        group_by,
        output_order,
        ..
    } = input.as_ref()
    else {
        panic!("expected inner Aggregate");
    };
    assert_eq!(group_by.len(), 2);
    assert_eq!(
        *output_order,
        vec![AggOutputSlot::GroupKey(0), AggOutputSlot::Aggregate(0)]
    );
    assert!(
        matches!(&projection[1], Projection::Computed { alias, .. } if alias == "uname"),
        "{projection:?}"
    );
}

#[test]
fn join_non_pk_table_columns_are_rejected_with_42803() {
    for sql in [
        "SELECT u.id, o.id, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
        "SELECT u.id, o.amount, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
        "SELECT u.id, UPPER(o.id), COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
        "SELECT u.id, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id HAVING o.amount > 0",
        "SELECT u.id, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id ORDER BY o.amount",
        "SELECT u.id, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id ORDER BY o.id",
    ] {
        assert_ungrouped(sql);
    }
}

#[test]
fn aggregate_arguments_and_filters_do_not_inject_pk_deps() {
    let SqlPlan::Aggregate { group_by, .. } = plan(
        "SELECT u.id, SUM(u.score), COUNT(*) FILTER (WHERE u.email <> '') \
         FROM users u GROUP BY u.id",
    ) else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 1);
}

#[test]
fn composite_pk_requires_every_key_column() {
    let SqlPlan::Aggregate { group_by, .. } =
        plan("SELECT region, id, label, SUM(val) FROM metrics GROUP BY region, id ORDER BY label")
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 3);

    for bad in [
        "SELECT region, label, SUM(val) FROM metrics GROUP BY region",
        "SELECT region, SUM(val) FROM metrics GROUP BY region HAVING label <> ''",
        "SELECT region, SUM(val) FROM metrics GROUP BY region ORDER BY label",
        "SELECT region, label, SUM(val) FROM metrics GROUP BY region, id + 1",
    ] {
        assert_ungrouped(bad);
    }
}

#[test]
fn grouping_sets_require_pk_in_every_set() {
    for bad in [
        "SELECT u.id, u.name, COUNT(*) FROM users u GROUP BY ROLLUP(u.id)",
        "SELECT u.id, u.name, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY ROLLUP(u.id, o.cat)",
        "SELECT u.id, u.name, COUNT(*) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY CUBE(u.id, o.cat)",
        "SELECT u.id, u.name, COUNT(*) FROM users u GROUP BY GROUPING SETS ((u.id), ())",
        "SELECT region, label, SUM(val) FROM metrics GROUP BY region, ROLLUP(id)",
    ] {
        assert_ungrouped(bad);
    }

    let SqlPlan::Aggregate {
        group_by,
        grouping_sets,
        ..
    } = plan(
        "SELECT u.id, u.name, o.cat, COUNT(o.id) FROM users u JOIN orders o ON u.id = o.user_id \
         GROUP BY u.id, ROLLUP(o.cat) ORDER BY u.email",
    )
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 4, "u.id, o.cat, u.name, u.email");
    assert_eq!(grouping_sets, Some(vec![vec![0, 1, 2, 3], vec![0, 2, 3]]));

    let SqlPlan::Aggregate {
        group_by,
        grouping_sets,
        ..
    } = plan("SELECT region, id, label, SUM(val) FROM metrics GROUP BY region, id, ROLLUP(val)")
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 4);
    assert_eq!(grouping_sets, Some(vec![vec![0, 1, 2, 3], vec![0, 1, 3]]));
}

#[test]
fn derived_table_with_id_is_rejected() {
    assert_ungrouped(
        "SELECT d.id, d.name, COUNT(*) FROM (SELECT id, name FROM users) AS d GROUP BY d.id",
    );
}

#[test]
fn temporal_multi_version_scans_disable_pk_dep() {
    assert_ungrouped("SELECT id, name, COUNT(*) FROM users_bt AS OF SYSTEM TIME NULL GROUP BY id");

    // AsOf reads one version snapshot, so PK dependency applies.
    let SqlPlan::Aggregate { group_by, .. } =
        plan("SELECT id, name, COUNT(*) FROM users_bt FOR SYSTEM_TIME AS OF 1000 GROUP BY id")
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 2);

    // ValidTime::Range must also skip PK dependency expansion.
    let (query, _) = parse_select_query("SELECT id, name, COUNT(*) FROM users_bt GROUP BY id");
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let functions = FunctionRegistry::new();
    let range_temporal = TemporalScope {
        system_time: SystemTimeScope::Current,
        valid_time: ValidTime::Range(1, 5),
    };
    let scope = TableScope::resolve_from(&PkCatalog, &functions, range_temporal, &select.from)
        .expect("scope");
    let clauses = plan_aggregate_clauses(select, None, &[], &scope, &range_temporal, &functions)
        .expect("clauses");
    assert_eq!(
        clauses.group_by.len(),
        1,
        "ValidTime::Range must not inject PK-dependent columns"
    );
}

#[test]
fn wildcards_expand_only_pk_grouped_declared_columns_skipping_audit_cols() {
    let SqlPlan::Aggregate {
        group_by,
        output_order,
        ..
    } = plan(
        "SELECT u.*, COUNT(o.id) FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
    )
    else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 4);
    assert_eq!(output_order.len(), 5);

    // Direct `plan_aggregate_clauses` call with unexpanded Wildcard + bitemporal strict table.
    let (query, temporal) = parse_select_query(
        "SELECT *, COUNT(o.id) FROM users_bt u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
    );
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let functions = FunctionRegistry::new();
    let scope = TableScope::resolve_from(&PkCatalog, &functions, temporal, &select.from)
        .expect("scope")
        .with_column_naming(ColumnNaming::JoinRow);
    let clauses =
        plan_aggregate_clauses(select, None, &[], &scope, &temporal, &functions).expect("clauses");
    let key_names: Vec<&str> = clauses
        .group_by
        .iter()
        .filter_map(|e| match e {
            SqlExpr::Column { table, name } => {
                assert_eq!(table.as_deref(), Some("u"), "orders columns must not leak");
                Some(name.as_str())
            }
            _ => None,
        })
        .collect();
    assert_eq!(key_names, vec!["id", "name", "email", "score"]);

    // QualifiedWildcard for PK-grouped `u` expands `u`; QualifiedWildcard for
    // non-PK-grouped `o` adds nothing.
    let (query, temporal) = parse_select_query(
        "SELECT u.*, o.*, COUNT(o.id) FROM users_bt u JOIN orders o ON u.id = o.user_id \
         GROUP BY u.id",
    );
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("expected select");
    };
    let clauses =
        plan_aggregate_clauses(select, None, &[], &scope, &temporal, &functions).expect("clauses");
    assert_eq!(clauses.group_by.len(), 4);
}

#[test]
fn output_alias_in_having_does_not_inject_pk_dep() {
    let SqlPlan::Aggregate { group_by, .. } = plan(
        "SELECT u.id, COUNT(o.id) AS total FROM users u JOIN orders o ON u.id = o.user_id \
         GROUP BY u.id HAVING total > 0 ORDER BY total",
    ) else {
        panic!("expected Aggregate");
    };
    assert_eq!(group_by.len(), 1);
}

#[test]
fn having_name_of_an_input_column_reads_the_column_not_the_alias() {
    let SqlPlan::Aggregate { having, .. } = plan(
        "SELECT u.id, COUNT(o.id) AS name FROM users u JOIN orders o ON u.id = o.user_id \
         GROUP BY u.id HAVING name > 'a'",
    ) else {
        panic!("expected Aggregate");
    };
    let having = format!("{having:?}").to_ascii_lowercase();
    assert!(having.contains("name"), "{having}");
    assert!(!having.contains("count"), "{having}");
}

#[test]
fn correlated_scalar_subquery_receives_pk_dep_hidden_from_output() {
    let SqlPlan::Subquery {
        input, projection, ..
    } = plan(
        "SELECT u.id, (SELECT MAX(l.val) FROM logs l WHERE l.uname = u.name) AS m \
         FROM users u GROUP BY u.id",
    )
    else {
        panic!("expected Subquery");
    };
    assert_eq!(projection.len(), 2);
    let SqlPlan::Join { left, on, .. } = input.as_ref() else {
        panic!("expected Join");
    };
    assert_eq!(*on, vec![("name".to_string(), "\0\0corr_0".to_string())]);
    assert!(
        matches!(left.as_ref(), SqlPlan::Aggregate { group_by, .. } if group_by.len() == 2),
        "{left:?}"
    );

    let joined_scalar = plan(
        "SELECT u.id, (SELECT MAX(l.val) FROM logs l WHERE l.uname = u.name) AS m \
         FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
    );
    assert!(matches!(joined_scalar, SqlPlan::Subquery { .. }));

    assert_ungrouped(
        "SELECT u.id, (SELECT MAX(l.val) FROM logs l WHERE l.cat = o.cat) AS m \
         FROM users u JOIN orders o ON u.id = o.user_id GROUP BY u.id",
    );
}
