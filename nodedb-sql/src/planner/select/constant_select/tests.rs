// SPDX-License-Identifier: Apache-2.0

use crate::error::SqlError;
use crate::types::*;

/// A catalog of one schemaless collection, `orders`.
struct Catalog;

impl SqlCatalog for Catalog {
    fn get_collection(
        &self,
        _: nodedb_types::DatabaseId,
        name: &str,
    ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
        if name != "orders" {
            return Ok(None);
        }
        Ok(Some(CollectionInfo {
            name: "orders".into(),
            engine: EngineType::DocumentSchemaless,
            columns: Vec::new(),
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(EngineType::DocumentSchemaless),
            text_indexes: None,
            vector_indexes: None,
        }))
    }
}

fn try_plan_select_sql(sql: &str) -> crate::error::Result<SqlPlan> {
    let mut plans = crate::plan_sql(sql, &Catalog)?;
    assert_eq!(plans.len(), 1, "{sql}: {plans:?}");
    Ok(plans.remove(0))
}

fn plan_select_sql(sql: &str) -> SqlPlan {
    try_plan_select_sql(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The one-row, zero-column relation every non-folded FROM-less SELECT
/// reads.
fn is_one_row(plan: &SqlPlan) -> bool {
    matches!(plan, SqlPlan::ConstantResult { columns, .. } if columns.is_empty())
}

/// The aggregate of `plan`, through a tail that evaluates its SELECT list.
fn aggregate_of(plan: &SqlPlan) -> &SqlPlan {
    match plan {
        SqlPlan::Aggregate { .. } => plan,
        SqlPlan::Subquery { input, .. } => aggregate_of(input),
        other => panic!("expected an aggregate, got {other:?}"),
    }
}

#[test]
fn a_plain_select_list_folds_to_its_row() {
    let plan = plan_select_sql("SELECT 1 AS one, 'a' AS letter");
    let SqlPlan::ConstantResult {
        columns, values, ..
    } = &plan
    else {
        panic!("expected ConstantResult, got {plan:?}");
    };
    assert_eq!(columns, &["one", "letter"]);
    assert_eq!(values, &[SqlValue::Int(1), SqlValue::String("a".into())]);
}

#[test]
fn a_true_where_keeps_the_folded_row() {
    let plan = plan_select_sql("SELECT 1 AS one WHERE true");
    assert!(
        matches!(&plan, SqlPlan::ConstantResult { columns, .. } if columns == &["one"]),
        "{plan:?}"
    );
}

/// A constant comparison folds at plan time: a true one keeps the folded
/// row, and a false one filters the constant row.
#[test]
fn a_constant_comparison_where_folds() {
    let kept = plan_select_sql("SELECT 1 AS one WHERE 1 = 1 AND 'a' < 'b'");
    assert!(
        matches!(&kept, SqlPlan::ConstantResult { columns, .. } if columns == &["one"]),
        "{kept:?}"
    );
    let dropped = plan_select_sql("SELECT 1 AS one WHERE 2 < 1");
    let SqlPlan::Subquery { input, filters, .. } = &dropped else {
        panic!("expected a filter tail, got {dropped:?}");
    };
    assert!(is_one_row(input), "{input:?}");
    assert_eq!(filters.len(), 1, "{filters:?}");
}

/// A WHERE that calls a volatile function folds for this execution only,
/// so its plan is never cached.
#[test]
fn a_volatile_where_is_never_cached() {
    let plan = plan_select_sql("SELECT 1 AS one WHERE now() IS NOT NULL");
    assert!(matches!(plan, SqlPlan::ConstantResult { .. }), "{plan:?}");
    assert_eq!(
        plan.cache_eligibility(),
        PlanCacheEligibility::DataDependent
    );
}

/// A predicate column is boolean, a NULL one included.
#[test]
fn a_predicate_column_casts_to_boolean() {
    let plan = plan_select_sql("SELECT 1 = 1 AS t, 1 = NULL AS n");
    let SqlPlan::ConstantResult {
        values, cast_types, ..
    } = &plan
    else {
        panic!("expected ConstantResult, got {plan:?}");
    };
    assert_eq!(values, &[SqlValue::Bool(true), SqlValue::Null]);
    assert_eq!(
        cast_types,
        &[Some("BOOLEAN".to_string()), Some("BOOLEAN".to_string())]
    );
}

#[test]
fn a_false_or_null_where_filters_the_constant_row() {
    for sql in ["SELECT 1 AS one WHERE false", "SELECT 1 AS one WHERE NULL"] {
        let plan = plan_select_sql(sql);
        let SqlPlan::Subquery {
            input,
            filters,
            projection,
            ..
        } = &plan
        else {
            panic!("{sql}: expected a tail, got {plan:?}");
        };
        assert!(is_one_row(input), "{sql}: {input:?}");
        assert_eq!(filters.len(), 1, "{sql}: {filters:?}");
        assert!(
            matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "one"),
            "{sql}: {projection:?}"
        );
    }
}

#[test]
fn a_non_boolean_where_is_a_datatype_mismatch() {
    for sql in ["SELECT 1 WHERE 2", "SELECT id FROM orders WHERE 2"] {
        match try_plan_select_sql(sql) {
            Err(SqlError::DatatypeMismatch { detail }) => assert_eq!(
                detail, "argument of WHERE must be type boolean, not type integer",
                "{sql}"
            ),
            other => panic!("{sql}: expected 42804, got {other:?}"),
        }
    }
}

#[test]
fn an_aggregate_reads_the_constant_row() {
    let plan = plan_select_sql("SELECT count(*), sum(2), max(5), avg(4)");
    let SqlPlan::Aggregate {
        input,
        group_by,
        aggregates,
        ..
    } = &plan
    else {
        panic!("expected Aggregate, got {plan:?}");
    };
    assert!(is_one_row(input), "{input:?}");
    assert!(group_by.is_empty());
    let functions: Vec<&str> = aggregates.iter().map(|a| a.function.as_str()).collect();
    assert_eq!(functions, ["count", "sum", "max", "avg"]);
}

#[test]
fn a_false_where_filters_the_row_below_the_aggregate() {
    let plan = plan_select_sql("SELECT count(*) AS n WHERE false");
    let SqlPlan::Aggregate { input, .. } = &plan else {
        panic!("expected Aggregate, got {plan:?}");
    };
    let SqlPlan::Subquery {
        input: row,
        filters,
        ..
    } = &**input
    else {
        panic!("expected a filter tail, got {input:?}");
    };
    assert!(is_one_row(row), "{row:?}");
    assert_eq!(filters.len(), 1);
}

#[test]
fn having_groups_the_constant_row() {
    let plan = plan_select_sql("SELECT 1 AS one HAVING false");
    let SqlPlan::Aggregate { having, .. } = aggregate_of(&plan) else {
        unreachable!("aggregate_of returns an aggregate");
    };
    assert_eq!(having.len(), 1, "{having:?}");
}

#[test]
fn group_by_groups_the_constant_row() {
    let plan = plan_select_sql("SELECT 1 AS k, count(*) AS n GROUP BY 1");
    let SqlPlan::Aggregate {
        input, group_by, ..
    } = aggregate_of(&plan)
    else {
        unreachable!("aggregate_of returns an aggregate");
    };
    assert!(is_one_row(input), "{input:?}");
    assert_eq!(group_by.len(), 1);
}

#[test]
fn a_computed_item_over_an_aggregate_takes_a_tail() {
    let plan = plan_select_sql("SELECT count(*) + 1 AS n");
    let SqlPlan::Subquery { projection, .. } = &plan else {
        panic!("expected a group-row tail, got {plan:?}");
    };
    assert!(
        matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "n"),
        "{projection:?}"
    );
}

#[test]
fn an_aggregate_beside_a_scalar_subquery_joins_above_the_group() {
    let plan = plan_select_sql("SELECT count(*) AS n, (SELECT max(amount) FROM orders) AS m");
    let SqlPlan::Subquery { input, .. } = &plan else {
        panic!("expected a tail over the joined group, got {plan:?}");
    };
    let SqlPlan::Join {
        left, join_type, ..
    } = &**input
    else {
        panic!("expected a scalar join, got {input:?}");
    };
    assert_eq!(*join_type, JoinType::ScalarCross);
    let SqlPlan::Aggregate { input: row, .. } = &**left else {
        panic!("expected the aggregate below the join, got {left:?}");
    };
    assert!(is_one_row(row), "{row:?}");
}

#[test]
fn an_exists_where_semi_joins_the_constant_row() {
    let plan = plan_select_sql("SELECT 1 AS one WHERE EXISTS (SELECT 1 FROM orders)");
    let SqlPlan::Join {
        left,
        join_type,
        projection,
        ..
    } = &plan
    else {
        panic!("expected a semi join, got {plan:?}");
    };
    assert_eq!(*join_type, JoinType::Semi);
    assert!(is_one_row(left), "{left:?}");
    assert!(
        matches!(projection.as_slice(), [Projection::Computed { alias, .. }] if alias == "one"),
        "{projection:?}"
    );
}

#[test]
fn an_aggregate_in_where_or_group_by_is_a_grouping_error() {
    for (sql, clause) in [
        ("SELECT 1 WHERE count(*) > 0", "WHERE"),
        ("SELECT count(*) GROUP BY 1", "GROUP BY"),
    ] {
        match try_plan_select_sql(sql) {
            Err(err) => assert_eq!(err, SqlError::AggregateInClause { clause }, "{sql}"),
            Ok(plan) => panic!("{sql} must not plan, got {plan:?}"),
        }
    }
}

#[test]
fn a_star_with_no_table_is_refused() {
    for sql in [
        "SELECT *",
        "SELECT *, 1",
        "SELECT 1, *",
        "SELECT *, count(*)",
        "SELECT *, (SELECT 1)",
        "SELECT * WHERE EXISTS (SELECT 1)",
    ] {
        let planned = try_plan_select_sql(sql);
        assert!(
            matches!(planned, Err(SqlError::Parse { .. })),
            "{sql}: {planned:?}"
        );
    }
    assert!(try_plan_select_sql("SELECT 1").is_ok());
}

/// A SELECT with no FROM answers as the same expression over a row does. It
/// never turns an operator it cannot fold into NULL.
#[test]
fn a_constant_select_evaluates_every_operator() {
    let t = || SqlValue::Bool(true);
    let f = || SqlValue::Bool(false);
    let text = |s: &str| SqlValue::String(s.into());
    for (expr, expected) in [
        ("'abc' LIKE 'a%'", t()),
        ("'abc' NOT LIKE 'a%'", f()),
        ("'ABC' ILIKE 'a%'", t()),
        ("'a%b' LIKE 'a!%b' ESCAPE '!'", t()),
        ("'axb' LIKE 'a!%b' ESCAPE '!'", f()),
        ("NULL LIKE 'a%'", SqlValue::Null),
        ("3 IN (1, 2, 3)", t()),
        ("3 NOT IN (1, 2, 3)", f()),
        ("4 IN (1, NULL)", SqlValue::Null),
        ("1 IN (1, NULL)", t()),
        ("3 BETWEEN 1 AND 5", t()),
        ("3 NOT BETWEEN 1 AND 5", f()),
        ("3 BETWEEN NULL AND 5", SqlValue::Null),
        ("'a' || 1", text("a1")),
        ("1 || 'a'", text("1a")),
        ("'a' || true", text("atrue")),
        ("'a' || 1.5", text("a1.5")),
        ("'x' || 2 || 'y'", text("x2y")),
        ("'a' || NULL", SqlValue::Null),
        ("1 + NULL", SqlValue::Null),
        (
            "CASE WHEN 'abc' LIKE 'a%' THEN 'yes' ELSE 'no' END",
            text("yes"),
        ),
        ("upper('a' || 1)", text("A1")),
        ("substring('abcd' FOR 2)", text("ab")),
        ("substring('abcd' FROM 0 FOR 3)", text("ab")),
        (
            "ARRAY[1] || ARRAY[2]",
            SqlValue::Array(vec![SqlValue::Int(1), SqlValue::Int(2)]),
        ),
        (
            "ARRAY[1] || 2",
            SqlValue::Array(vec![SqlValue::Int(1), SqlValue::Int(2)]),
        ),
    ] {
        let SqlPlan::ConstantResult { values, .. } = plan_select_sql(&format!("SELECT {expr}"))
        else {
            panic!("{expr} must fold");
        };
        assert_eq!(values, [expected], "{expr}");
    }
}

/// A cast to a type the evaluator does not hold is refused. NULL would read as
/// an answer.
#[test]
fn a_constant_cast_to_an_unknown_type_is_refused() {
    let error = try_plan_select_sql("SELECT CAST('10:00' AS time)")
        .expect_err("no TIME value exists to answer with");
    assert!(matches!(error, SqlError::Unsupported { .. }), "{error:?}");
}

/// A cast to `date` answers with the day.
#[test]
fn a_constant_cast_to_date_is_answered() {
    let plan = try_plan_select_sql("SELECT CAST('2024-01-01 10:00:00' AS date)").expect("planned");
    let SqlPlan::ConstantResult { values, .. } = plan else {
        panic!("expected a constant result, got {plan:?}");
    };
    assert_eq!(values, [SqlValue::String("2024-01-01".into())]);
}

/// `+` and `-` read a `DATE` operand as a day.
#[test]
fn constant_dates_add_and_subtract_days() {
    for (expr, expected) in [
        ("DATE '2024-01-03' - DATE '2024-01-01'", SqlValue::Int(2)),
        (
            "(DATE '2024-01-01') + 1",
            SqlValue::String("2024-01-02".into()),
        ),
        (
            "'2024-01-01'::date - 1",
            SqlValue::String("2023-12-31".into()),
        ),
    ] {
        let sql = format!("SELECT {expr}");
        let SqlPlan::ConstantResult { values, .. } = plan_select_sql(&sql) else {
            panic!("{sql} must fold");
        };
        assert_eq!(values, [expected], "{sql}");
    }
    let error = try_plan_select_sql("SELECT DATE '2024-01-03' + DATE '2024-01-01'")
        .expect_err("two dates have no sum");
    assert!(
        matches!(error, SqlError::UndefinedOperator { .. }),
        "{error:?}"
    );
}

/// `||` joins two documents, and a document with an untyped literal.
#[test]
fn constant_documents_concatenate() {
    for expr in [
        "'[1]'::jsonb || '[2]'::jsonb",
        "'[1]'::jsonb || '[2]'",
        "'1'::jsonb || '2'::jsonb",
    ] {
        let sql = format!("SELECT {expr}");
        let SqlPlan::ConstantResult { values, .. } = plan_select_sql(&sql) else {
            panic!("{sql} must fold");
        };
        assert_eq!(
            values,
            [SqlValue::Array(vec![SqlValue::Int(1), SqlValue::Int(2)])],
            "{sql}"
        );
    }
}
