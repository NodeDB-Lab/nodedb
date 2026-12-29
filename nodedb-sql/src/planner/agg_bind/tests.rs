// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::parser::statement::parse_sql;
use crate::resolver::columns::ResolvedTable;
use crate::types::{CollectionInfo, ColumnInfo, EngineType, SqlDataType};

/// A scope over `t` declaring the given columns.
fn scope_with(columns: &[&str]) -> TableScope {
    let info = CollectionInfo {
        name: "t".into(),
        engine: EngineType::DocumentStrict,
        columns: columns
            .iter()
            .map(|name| ColumnInfo {
                name: (*name).to_string(),
                data_type: SqlDataType::String,
                nullable: true,
                is_primary_key: false,
                default: None,
                raw_type: None,
                int_width: None,
                float_width: None,
            })
            .collect(),
        primary_key: None,
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: CollectionInfo::open_schema_for(EngineType::DocumentStrict),
        text_indexes: None,
        vector_indexes: None,
    };
    TableScope::single(ResolvedTable {
        name: "t".into(),
        alias: None,
        info,
    })
    .expect("single relation scope")
}

/// The HAVING clause of `sql` with its SELECT-list aliases substituted,
/// over a scope that declares no column.
fn resolved_having(sql: &str) -> String {
    resolved_having_in(sql, None)
}

fn resolved_having_in(sql: &str, inputs: Option<&InputColumns>) -> String {
    let statements = parse_sql(sql).expect("parses");
    let ast::Statement::Query(query) = &statements[0] else {
        panic!("not a query: {sql}");
    };
    let ast::SetExpr::Select(select) = query.body.as_ref() else {
        panic!("not a SELECT: {sql}");
    };
    let having = select.having.as_ref().expect("a HAVING clause");
    resolve_select_aliases(having, &select.projection, &FunctionRegistry::new(), inputs).to_string()
}

#[test]
fn an_alias_resolves_at_any_expression_depth() {
    for predicate in [
        "total > 0",
        "(total) > 0",
        "-total > 0",
        "ROUND(total, 1) > 0",
        "CASE WHEN total > 0 THEN 1 ELSE total END = 1",
        "CAST(total AS BIGINT) > 0",
        "total IN (1, 2)",
        "total BETWEEN 1 AND 2",
    ] {
        let resolved = resolved_having(&format!(
            "SELECT SUM(a) AS total FROM t GROUP BY k HAVING {predicate}"
        ));
        assert!(resolved.contains("SUM(a)"), "{predicate}: {resolved}");
        assert!(!resolved.contains("total"), "{predicate}: {resolved}");
    }
}

/// An alias over a column of its own name does not resolve twice.
#[test]
fn an_alias_expression_is_not_walked_again() {
    assert_eq!(
        resolved_having("SELECT SUM(x) AS x FROM t GROUP BY k HAVING ROUND(x) > 0"),
        "ROUND(SUM(x)) > 0"
    );
}

#[test]
fn an_aggregate_argument_keeps_its_column() {
    assert_eq!(
        resolved_having("SELECT k AS b, SUM(b) AS t FROM x GROUP BY k HAVING SUM(b) > 0"),
        "SUM(b) > 0"
    );
}

#[test]
fn a_subquery_keeps_its_own_names() {
    assert_eq!(
        resolved_having(
            "SELECT SUM(a) AS total FROM t GROUP BY k HAVING total IN (SELECT total FROM y)"
        ),
        "SUM(a) IN (SELECT total FROM y)"
    );
}

#[test]
fn a_name_no_alias_holds_stays() {
    assert_eq!(
        resolved_having("SELECT SUM(a) AS total FROM t GROUP BY k HAVING k > 0"),
        "k > 0"
    );
}

fn group_key(name: &str) -> SqlExpr {
    SqlExpr::Column {
        table: None,
        name: name.to_string(),
    }
}

#[test]
fn a_declared_column_wins_over_an_aggregate_alias_in_having() {
    let scope = scope_with(&["id", "g", "v"]);
    let inputs = InputColumns {
        scope: &scope,
        group_by: &[],
    };
    assert_eq!(
        resolved_having_in(
            "SELECT SUM(v) AS g FROM t GROUP BY g HAVING g = 'a'",
            Some(&inputs)
        ),
        "g = 'a'"
    );
    assert_eq!(
        resolved_having_in(
            "SELECT SUM(v) AS g FROM t GROUP BY g HAVING g > 4",
            Some(&inputs)
        ),
        "g > 4"
    );
}

#[test]
fn a_group_key_wins_over_an_alias_when_the_collection_declares_no_column() {
    let scope = TableScope::new();
    let keys = [group_key("g")];
    let inputs = InputColumns {
        scope: &scope,
        group_by: &keys,
    };
    assert_eq!(
        resolved_having_in(
            "SELECT SUM(v) AS g FROM t GROUP BY g HAVING g = 'a'",
            Some(&inputs)
        ),
        "g = 'a'"
    );
}

#[test]
fn an_alias_resolves_in_having_when_no_input_has_its_name() {
    let scope = scope_with(&["id", "g", "v"]);
    let keys = [group_key("g")];
    let inputs = InputColumns {
        scope: &scope,
        group_by: &keys,
    };
    assert_eq!(
        resolved_having_in(
            "SELECT g, SUM(v) AS s FROM t GROUP BY g HAVING s > 2",
            Some(&inputs)
        ),
        "SUM(v) > 2"
    );
}

#[test]
fn an_alias_wins_over_a_column_without_input_columns() {
    assert_eq!(
        resolved_having("SELECT SUM(v) AS g FROM t GROUP BY g HAVING g > 4"),
        "SUM(v) > 4"
    );
}

/// A catalog holding `orders (id, st, n)`.
fn orders_catalog() -> crate::valid_time::test_catalog::Catalog {
    let col = |name: &str, data_type: SqlDataType, is_primary_key: bool| ColumnInfo {
        name: name.to_string(),
        data_type,
        nullable: !is_primary_key,
        is_primary_key,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    };
    crate::valid_time::test_catalog::Catalog(vec![CollectionInfo {
        name: "orders".into(),
        engine: EngineType::DocumentStrict,
        columns: vec![
            col("id", SqlDataType::Int64, true),
            col("st", SqlDataType::String, false),
            col("n", SqlDataType::Int64, false),
        ],
        primary_key: Some("id".into()),
        has_auto_tier: false,
        indexes: Vec::new(),
        bitemporal: false,
        primary: nodedb_types::PrimaryEngine::Document,
        vector_primary: None,
        partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
        open_schema: false,
        text_indexes: None,
        vector_indexes: None,
    }])
}

#[test]
fn aggregates_with_uppercase_string_literals_plan_cleanly() {
    use crate::types::SqlPlan;
    use crate::valid_time::test_catalog::plan;

    let cat = orders_catalog();
    for sql in [
        "SELECT sum(CASE WHEN st = 'ACTIVE' THEN n ELSE 0 END) FROM orders",
        "SELECT count(*) FILTER (WHERE st = 'ACTIVE') FROM orders",
        "SELECT count(DISTINCT length('B')) FROM orders",
        "SELECT st, count(('ab' || 'B')) FROM orders GROUP BY st ORDER BY st",
        "SELECT count(st || 'B'), max(st || 'B') FROM orders",
    ] {
        let planned = plan(sql, &cat).unwrap_or_else(|e| panic!("{sql} failed to plan: {e}"));
        assert!(
            matches!(
                planned,
                SqlPlan::Aggregate { .. } | SqlPlan::Subquery { .. }
            ),
            "unexpected plan for `{sql}`: {planned:?}"
        );
    }
}

/// A computed item over a qualified aggregate reads the aggregate the plan
/// computes, in each clause and over each single relation.
#[test]
fn a_qualified_aggregate_over_one_table_matches_the_plan() {
    use crate::valid_time::test_catalog::plan;

    let cat = orders_catalog();
    for sql in [
        "SELECT round(avg(o.n)) FROM orders o",
        "SELECT round(avg(orders.n)) FROM orders",
        "SELECT max(O.N) + 1 AS m FROM orders O",
        "SELECT round(sum(o.n * 2)) FROM orders o",
        "SELECT upper(o.st), count(o.n) FILTER (WHERE o.n > 1) + 1 FROM orders o GROUP BY o.st",
        "SELECT o.st, sum(o.n) / count(*) FROM orders o GROUP BY o.st ORDER BY max(o.n) + 1",
        "SELECT o.st FROM orders o GROUP BY o.st HAVING max(o.n) + 1 > 5",
        "SELECT DISTINCT max(o.n) + 1 FROM orders o GROUP BY o.st",
        "SELECT q.st, sum(q.n) * 2 FROM (SELECT st, n FROM orders) q GROUP BY q.st",
        "WITH q AS (SELECT st, n FROM orders) SELECT sum(q.n) * 2 FROM q",
        "SELECT id FROM orders WHERE n > (SELECT round(avg(o.n)) FROM orders o)",
        "SELECT o.st, max(o.n) + 1 FROM orders o WHERE o.n > (SELECT count(*) FROM orders) - 9 \
         GROUP BY o.st ORDER BY max(o.n) + 1",
        "SELECT st, max(n) + 1 FROM orders WHERE n IN (SELECT n FROM orders) GROUP BY st ORDER BY st",
        "SELECT round(avg(o.n)) FROM orders o WHERE NOT EXISTS (SELECT 1 FROM orders x WHERE x.n = o.n)",
        "SELECT DISTINCT max(o.n) + 1 FROM orders o WHERE o.n IN (SELECT n FROM orders) GROUP BY o.st",
    ] {
        plan(sql, &cat).unwrap_or_else(|e| panic!("{sql} failed to plan: {e}"));
    }
}
