// SPDX-License-Identifier: Apache-2.0

//! Plan-time column types for finalized group rows (aggregates and GROUP BY keys).

use nodedb_query::cast::IntWidth;

use super::function_call::function_arg_type;
use super::operand_type::{
    CompareClass, OperandType, PG_BOOLEAN, PG_FLOAT8, PG_NUMERIC, PG_TEXT, PgType, pg_integer,
};
use crate::planner::agg_naming::{aggregate_output_key, aggregate_row_name};
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::derived::column_from_pg_type;
use crate::types::{AggregateExpr, ColumnInfo, SqlExpr};

/// Typed output columns for finalized group rows so post-aggregate SELECT items
/// and HAVING predicates coerce untyped literals against each aggregate or
/// computed GROUP BY key's PostgreSQL result type.
pub(crate) fn group_row_column_types(
    group_by: &[SqlExpr],
    key_names: &[String],
    row_names: &[String],
    aggregates: &[AggregateExpr],
    scope: &TableScope,
    bind_canonical: bool,
) -> Vec<ColumnInfo> {
    let mut columns = Vec::new();
    for (index, key) in group_by.iter().enumerate() {
        let Some(key_name) = key_names.get(index) else {
            continue;
        };
        let row_name = row_names.get(index).unwrap_or(key_name);
        match key {
            SqlExpr::Column { table, name } => {
                if !row_name.eq_ignore_ascii_case(name)
                    && let Some(col) = scope.declared_column(table.as_deref(), name)
                {
                    let mut aliased = col.clone();
                    aliased.name = row_name.clone();
                    aliased.is_primary_key = false;
                    columns.push(aliased);
                }
            }
            other => {
                if let Some(pg) = group_key_pg_type(other, scope) {
                    columns.push(column_from_pg_type(key_name, pg));
                    if !row_name.eq_ignore_ascii_case(key_name) {
                        columns.push(column_from_pg_type(row_name, pg));
                    }
                }
            }
        }
    }
    for agg in aggregates {
        let Some(pg) = aggregate_pg_type(agg, scope) else {
            continue;
        };
        if bind_canonical {
            let key = aggregate_output_key(agg);
            columns.push(column_from_pg_type(&key, pg));
        } else {
            if !key_names.iter().any(|k| k.eq_ignore_ascii_case(&agg.alias)) {
                columns.push(column_from_pg_type(&agg.alias, pg));
            }
            let shadowed = aggregate_row_name(&agg.alias, key_names);
            if !shadowed.eq_ignore_ascii_case(&agg.alias) {
                columns.push(column_from_pg_type(&shadowed, pg));
            }
        }
    }
    columns
}

fn group_key_pg_type(expr: &SqlExpr, scope: &TableScope) -> Option<PgType> {
    let col_scope = ColumnScope::Relations(scope);
    if let SqlExpr::Function { name, args, .. } = expr
        && name.eq_ignore_ascii_case("time_bucket")
    {
        let mut cols = args.iter().filter(|a| matches!(a, SqlExpr::Column { .. }));
        if let (Some(col), None) = (cols.next(), cols.next())
            && let OperandType::Typed(pg) = function_arg_type(col, &col_scope)
            && matches!(pg.class, CompareClass::Instant | CompareClass::Numeric)
        {
            return Some(pg);
        }
    }
    match function_arg_type(expr, &col_scope) {
        OperandType::Typed(pg) => Some(pg),
        OperandType::Untyped | OperandType::Unknown => None,
    }
}

fn aggregate_pg_type(agg: &AggregateExpr, scope: &TableScope) -> Option<PgType> {
    let col_scope = ColumnScope::Relations(scope);
    let arg_type = || {
        agg.args
            .first()
            .map(|arg| function_arg_type(arg, &col_scope))
    };
    match agg.function.as_str() {
        "count" | "approx_count_distinct" => Some(pg_integer(IntWidth::Int8)),
        "min" | "max" => match arg_type() {
            Some(OperandType::Typed(pg)) => Some(pg),
            _ => None,
        },
        "sum" => match arg_type() {
            Some(OperandType::Typed(pg)) if pg.class == CompareClass::Numeric => match pg.name {
                "smallint" | "integer" => Some(pg_integer(IntWidth::Int8)),
                "bigint" | "numeric" => Some(PG_NUMERIC),
                "real" | "double precision" => Some(PG_FLOAT8),
                _ => None,
            },
            _ => None,
        },
        "avg" | "avg_distinct" => match arg_type() {
            Some(OperandType::Typed(pg)) if pg.class == CompareClass::Numeric => match pg.name {
                "real" | "double precision" => Some(PG_FLOAT8),
                "smallint" | "integer" | "bigint" | "numeric" => Some(PG_NUMERIC),
                _ => None,
            },
            _ => None,
        },
        "stddev" | "stddev_pop" | "stddev_samp" | "variance" | "var_pop" | "var_samp"
        | "approx_percentile" | "percentile_cont" | "ts_stddev" => Some(PG_FLOAT8),
        "bool_and" | "bool_or" | "every" => Some(PG_BOOLEAN),
        "string_agg" => Some(PG_TEXT),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::plan_sql;
    use crate::types::{
        CollectionInfo, ColumnInfo, EngineType, Projection, SqlCatalog, SqlCatalogError,
        SqlDataType, SqlExpr, SqlPlan, SqlValue,
    };

    struct Catalog;

    impl SqlCatalog for Catalog {
        fn get_collection(
            &self,
            _: nodedb_types::DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            if name != "t" {
                return Ok(None);
            }
            let col = |name: &str, data_type: SqlDataType, pk: bool| ColumnInfo {
                name: name.into(),
                data_type,
                nullable: !pk,
                is_primary_key: pk,
                default: None,
                raw_type: None,
                int_width: None,
                float_width: None,
            };
            Ok(Some(CollectionInfo {
                name: "t".into(),
                engine: EngineType::DocumentStrict,
                columns: vec![
                    col("id", SqlDataType::Int64, true),
                    col("g", SqlDataType::String, false),
                    col("ts", SqlDataType::Timestamp, false),
                    col("tstz", SqlDataType::Timestamptz, false),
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
            }))
        }
    }

    #[test]
    fn coalesce_over_max_timestamp_coerces_fallback_literal() {
        let plans =
            plan_sql("SELECT coalesce(max(ts), '2024-02-02') FROM t", &Catalog).expect("plans");
        let SqlPlan::Subquery { projection, .. } = &plans[0] else {
            panic!("expected Subquery tail, got {:?}", plans[0]);
        };
        let Projection::Computed { expr, .. } = &projection[0] else {
            panic!("expected Computed projection, got {:?}", projection[0]);
        };
        let SqlExpr::Function { name, args, .. } = expr else {
            panic!("expected coalesce call, got {expr:?}");
        };
        assert_eq!(name, "coalesce");
        assert!(
            matches!(args.get(1), Some(SqlExpr::Literal(SqlValue::Timestamp(_)))),
            "expected coerced Timestamp literal, got {:?}",
            args.get(1)
        );
    }

    #[test]
    fn coalesce_over_max_timestamptz_and_grouped_coerces_literal() {
        let plans = plan_sql(
            "SELECT g, coalesce(max(tstz), '2024-02-02') FROM t GROUP BY g",
            &Catalog,
        )
        .expect("plans");
        let SqlPlan::Subquery { projection, .. } = &plans[0] else {
            panic!("expected Subquery tail, got {:?}", plans[0]);
        };
        let Projection::Computed { expr, .. } = &projection[1] else {
            panic!("expected Computed projection, got {:?}", projection[1]);
        };
        let SqlExpr::Function { args, .. } = expr else {
            panic!("expected coalesce call, got {expr:?}");
        };
        assert!(
            matches!(
                args.get(1),
                Some(SqlExpr::Literal(SqlValue::Timestamptz(_)))
            ),
            "expected coerced Timestamptz literal, got {:?}",
            args.get(1)
        );
    }

    #[test]
    fn coalesce_over_max_timestamp_rejects_invalid_date_literal() {
        let err = plan_sql("SELECT coalesce(max(ts), 'not-a-date') FROM t", &Catalog)
            .expect_err("must reject invalid timestamp literal");
        assert!(
            matches!(err, SqlError::InvalidDatetimeFormat { .. }),
            "expected InvalidDatetimeFormat, got {err:?}"
        );
    }

    #[test]
    fn case_over_max_timestamp_and_having_coerce_literals() {
        let plans = plan_sql(
            "SELECT CASE WHEN max(ts) IS NULL THEN '2024-02-02' ELSE max(ts) END \
             FROM t GROUP BY g HAVING max(ts) > '2024-01-01'",
            &Catalog,
        )
        .expect("plans");
        let SqlPlan::Subquery {
            input, projection, ..
        } = &plans[0]
        else {
            panic!("expected Subquery tail, got {:?}", plans[0]);
        };
        let Projection::Computed {
            expr: SqlExpr::Case { when_then, .. },
            ..
        } = &projection[0]
        else {
            panic!("expected Case projection, got {:?}", projection[0]);
        };
        assert!(
            matches!(&when_then[0].1, SqlExpr::Literal(SqlValue::Timestamp(_))),
            "expected Timestamp literal in CASE THEN, got {:?}",
            when_then[0].1
        );
        let SqlPlan::Aggregate { having, .. } = input.as_ref() else {
            panic!("expected Aggregate input, got {input:?}");
        };
        assert!(
            matches!(
                &having[0].expr,
                crate::types::FilterExpr::Expr(SqlExpr::BinaryOp { right, .. })
                    if matches!(right.as_ref(), SqlExpr::Literal(SqlValue::Timestamp(_)))
            ),
            "expected Timestamp value in HAVING filter, got {:?}",
            having[0]
        );
    }

    #[test]
    fn aliased_count_shadowing_timestamp_column_uses_aggregate_type() {
        let plans = plan_sql(
            "SELECT count(*) AS ts, coalesce(count(*), '10') FROM t",
            &Catalog,
        )
        .expect("plans");
        let SqlPlan::Subquery { projection, .. } = &plans[0] else {
            panic!("expected Subquery tail, got {:?}", plans[0]);
        };
        let Projection::Computed {
            expr: SqlExpr::Function { args, .. },
            ..
        } = &projection[1]
        else {
            panic!("expected coalesce projection, got {:?}", projection[1]);
        };
        assert!(
            matches!(args.get(1), Some(SqlExpr::Literal(SqlValue::Int(10)))),
            "expected Int(10) coerced against count(*), got {:?}",
            args.get(1)
        );
    }
}
