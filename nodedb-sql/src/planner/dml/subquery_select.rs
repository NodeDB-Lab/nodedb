// SPDX-License-Identifier: Apache-2.0

//! Selection subquery planning for `UPDATE ... WHERE <subquery>`,
//! `DELETE ... WHERE <subquery>` and `DELETE ... LIMIT <n>`.

use std::ops::ControlFlow;

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::statement::parse_sql;
use crate::temporal::TemporalScope;
use crate::types::{CollectionInfo, DmlSelectionQuery, EngineType, SqlCatalog};

/// Whether `expr` contains any SQL subquery construct (`(SELECT ...)`,
/// `EXISTS (...)`, `IN (SELECT ...)`).
pub(super) fn expr_contains_subquery(expr: &ast::Expr) -> bool {
    ast::visit_expressions(expr, |node| match node {
        ast::Expr::Subquery(_) | ast::Expr::Exists { .. } | ast::Expr::InSubquery { .. } => {
            ControlFlow::Break(())
        }
        _ => ControlFlow::Continue(()),
    })
    .is_break()
}

/// Primary-key columns identifying each target row of `info`.
///
/// Composite-keyed tables emit all declared key columns in schema order.
/// Unkeyed collections fall back to their engine's canonical identity column
/// (`_rowid` for strict documents, `key` for KV, `id` otherwise).
pub(super) fn selection_key_columns(info: &CollectionInfo) -> Vec<String> {
    let mut keys: Vec<String> = info
        .columns
        .iter()
        .filter(|col| col.is_primary_key)
        .map(|col| col.name.clone())
        .collect();
    if keys.is_empty()
        && let Some(pk) = &info.primary_key
    {
        keys.push(pk.clone());
    }
    if keys.is_empty() {
        let fallback = match info.engine {
            EngineType::DocumentStrict => nodedb_types::ROWID_COLUMN,
            EngineType::KeyValue => "key",
            _ => "id",
        };
        keys.push(fallback.to_string());
    }
    keys
}

/// The rows a write selects: `[WHERE <predicate>] [LIMIT <limit>]`.
pub(super) struct RowSelection<'a> {
    pub predicate: Option<&'a ast::Expr>,
    pub limit: Option<usize>,
}

/// Collect top-level `AND` conjuncts (flattening nested parentheses/ANDs)
/// that contain no SQL subquery.
fn collect_non_subquery_conjuncts<'a>(expr: &'a ast::Expr, out: &mut Vec<&'a ast::Expr>) {
    match expr {
        ast::Expr::Nested(inner) => collect_non_subquery_conjuncts(inner, out),
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            collect_non_subquery_conjuncts(left, out);
            collect_non_subquery_conjuncts(right, out);
        }
        other if !expr_contains_subquery(other) => out.push(other),
        _ => {}
    }
}

/// Plan `SELECT <where_ref>.<pk_cols> FROM <target_factor> <selection>`
/// through the full SQL SELECT + subquery planner and optimizer.
pub(super) fn plan_dml_selection_query(
    target_factor: &ast::TableFactor,
    where_ref: &str,
    selection: RowSelection<'_>,
    info: &CollectionInfo,
    catalog: &dyn SqlCatalog,
) -> Result<DmlSelectionQuery> {
    let key_columns = selection_key_columns(info);
    let mut stmts = parse_sql("SELECT 1")?;
    let Some(ast::Statement::Query(mut query)) = stmts.pop() else {
        return Err(SqlError::Parse {
            detail: "failed to initialize DML selection query template".into(),
        });
    };
    let ast::SetExpr::Select(mut select) = *query.body else {
        return Err(SqlError::Parse {
            detail: "failed to initialize DML selection body template".into(),
        });
    };
    select.projection = key_columns
        .iter()
        .map(|col| {
            ast::SelectItem::UnnamedExpr(ast::Expr::CompoundIdentifier(vec![
                ast::Ident::with_quote('"', where_ref),
                ast::Ident::with_quote('"', col),
            ]))
        })
        .collect();
    select.from = vec![ast::TableWithJoins {
        relation: target_factor.clone(),
        joins: Vec::new(),
    }];
    select.selection = selection.predicate.cloned();
    *query.body = ast::SetExpr::Select(select);
    if let Some(max) = selection.limit {
        query.limit_clause = Some(ast::LimitClause::LimitOffset {
            limit: Some(ast::Expr::value(ast::Value::Number(max.to_string(), false))),
            offset: None,
            limit_by: Vec::new(),
        });
    }

    let functions = FunctionRegistry::new();
    let planned =
        crate::planner::select::plan_query(&query, catalog, &functions, TemporalScope::default())?;
    let optimized = crate::optimizer::optimize(planned, catalog)?;
    let mut residual_exprs = Vec::new();
    if let Some(predicate) = selection.predicate {
        collect_non_subquery_conjuncts(predicate, &mut residual_exprs);
    }
    let residual_filters = if residual_exprs.is_empty() {
        Vec::new()
    } else {
        let target_scope = crate::resolver::columns::TableScope::single(
            crate::resolver::columns::ResolvedTable {
                name: info.name.clone(),
                alias: (where_ref != info.name).then(|| where_ref.to_string()),
                info: info.clone(),
            },
        )?;
        let mut out = Vec::new();
        for conj in residual_exprs {
            match crate::planner::ast_helpers::strip_and_convert_filters_with_catalog(
                vec![conj.clone()],
                where_ref,
                &target_scope,
                catalog,
            ) {
                Ok(converted) => out.extend(converted),
                // Expressions supported only by the SELECT planner cannot be
                // pushed as a `Filter`; the selection query still evaluated them.
                Err(SqlError::Unsupported { .. } | SqlError::FeatureNotSupported { .. }) => {}
                Err(other) => return Err(other),
            }
        }
        out
    };
    Ok(DmlSelectionQuery {
        query: Box::new(optimized),
        key_columns,
        residual_filters,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::plan_sql;
    use crate::planner::cte::inline_cte;
    use crate::types::*;
    use crate::valid_time::test_catalog::{Catalog, collection};
    use nodedb_types::{PrimaryEngine, VectorPrimaryConfig};

    fn multi_engine_catalog() -> Catalog {
        let mut strict_no_pk = CollectionInfo {
            name: "strict_rowid".to_string(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                ColumnInfo {
                    name: "_rowid".to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                    is_primary_key: true,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
                ColumnInfo {
                    name: "v".to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
            ],
            primary_key: Some("_rowid".to_string()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        };
        strict_no_pk.columns[0].is_primary_key = true;

        let composite_col = CollectionInfo {
            name: "col_comp".to_string(),
            engine: EngineType::Columnar,
            columns: vec![
                ColumnInfo {
                    name: "a".to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                    is_primary_key: true,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
                ColumnInfo {
                    name: "b".to_string(),
                    data_type: SqlDataType::String,
                    nullable: false,
                    is_primary_key: true,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
                ColumnInfo {
                    name: "v".to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: false,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                },
            ],
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: PrimaryEngine::Columnar,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        };

        let mut vec_prim = collection("vec_t", EngineType::DocumentStrict, false);
        vec_prim.primary = PrimaryEngine::Vector;
        vec_prim.vector_primary = Some(VectorPrimaryConfig {
            vector_field: "vec".to_string(),
            dim: 3,
            ..VectorPrimaryConfig::default()
        });
        vec_prim.columns.push(ColumnInfo {
            name: "vec".to_string(),
            data_type: SqlDataType::Vector(3),
            nullable: false,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        });

        Catalog(vec![
            collection("strict_t", EngineType::DocumentStrict, false),
            collection("schemaless_t", EngineType::DocumentSchemaless, false),
            collection("col_t", EngineType::Columnar, false),
            collection("kv_t", EngineType::KeyValue, false),
            collection("spatial_t", EngineType::Spatial, false),
            collection("pick", EngineType::DocumentStrict, false),
            strict_no_pk,
            composite_col,
            vec_prim,
        ])
    }

    #[test]
    fn issue_537_rejects_update_and_delete_join_and_using_loudly() {
        let catalog = multi_engine_catalog();
        for sql in [
            "UPDATE strict_t JOIN pick ON strict_t.id = pick.id SET v = 0",
            "UPDATE schemaless_t JOIN pick ON schemaless_t.id = pick.id SET v = 0",
            "UPDATE col_t JOIN pick ON col_t.id = pick.id SET v = 0",
            "UPDATE kv_t JOIN pick ON kv_t.id = pick.id SET v = 0",
            "DELETE FROM strict_t JOIN pick ON strict_t.id = pick.id",
            "DELETE strict_t FROM strict_t JOIN pick ON strict_t.id = pick.id",
            "DELETE FROM strict_t JOIN no_such ON strict_t.id = no_such.id",
            "DELETE FROM strict_t USING pick WHERE strict_t.id = pick.id",
            "DELETE FROM strict_t USING pick",
            "DELETE FROM strict_t, pick",
            "UPDATE strict_t SET v = 0 OUTPUT INSERTED.v",
            "DELETE FROM strict_t OUTPUT DELETED.v",
            "UPDATE OR IGNORE strict_t SET v = 0 WHERE id = 1",
        ] {
            let err = plan_sql(sql, &catalog).expect_err(sql);
            assert!(
                matches!(err, SqlError::FeatureNotSupported { .. }),
                "{sql}: expected FeatureNotSupported, got {err:?}"
            );
        }

        let order_err = plan_sql("UPDATE strict_t SET v = 0 ORDER BY id", &catalog)
            .expect_err("UPDATE ORDER BY must be rejected");
        assert!(
            matches!(
                order_err,
                SqlError::Unsupported { .. } | SqlError::Parse { .. }
            ),
            "{order_err:?}"
        );
    }

    #[test]
    fn issue_538_where_subqueries_plan_across_all_engines() {
        let catalog = multi_engine_catalog();
        for (table, expected_keys) in [
            ("strict_t", vec!["id"]),
            ("schemaless_t", vec!["id"]),
            ("col_t", vec!["id"]),
            ("kv_t", vec!["id"]),
            ("spatial_t", vec!["id"]),
            ("strict_rowid", vec!["_rowid"]),
            ("col_comp", vec!["a", "b"]),
        ] {
            let update_sql = format!(
                "UPDATE {table} SET v = 9 WHERE v IN (SELECT id FROM pick ORDER BY id LIMIT 1)"
            );
            let mut plans = plan_sql(&update_sql, &catalog).expect(&update_sql);
            assert_eq!(plans.len(), 1);
            let plan = plans.pop().expect("one plan");
            assert!(plan.has_unresolved_dml_selection());
            assert_eq!(
                plan.cache_eligibility(),
                PlanCacheEligibility::DataDependent
            );
            match plan {
                SqlPlan::Update {
                    filters,
                    target_keys,
                    selection_query: Some(sel),
                    ..
                } => {
                    assert!(filters.is_empty());
                    assert!(target_keys.is_empty());
                    assert_eq!(sel.key_columns, expected_keys);
                }
                other => panic!("unexpected plan for {update_sql}: {other:?}"),
            }

            let delete_sql = format!(
                "DELETE FROM {table} AS tgt WHERE EXISTS (SELECT 1 FROM pick WHERE pick.id = tgt.v) AND v NOT IN (SELECT id FROM pick)"
            );
            let mut plans = plan_sql(&delete_sql, &catalog).expect(&delete_sql);
            assert_eq!(plans.len(), 1);
            let plan = plans.pop().expect("one plan");
            assert!(plan.has_unresolved_dml_selection());
            assert_eq!(
                plan.cache_eligibility(),
                PlanCacheEligibility::DataDependent
            );
            match plan {
                SqlPlan::Delete {
                    filters,
                    target_keys,
                    selection_query: Some(sel),
                    ..
                } => {
                    assert!(filters.is_empty());
                    assert!(target_keys.is_empty());
                    assert_eq!(sel.key_columns, expected_keys);
                }
                other => panic!("unexpected plan for {delete_sql}: {other:?}"),
            }
        }

        let vec_plans = plan_sql(
            "UPDATE vec_t SET v = 4 WHERE id IN (SELECT id FROM pick)",
            &catalog,
        )
        .expect("vector_primary update subquery");
        assert!(vec_plans[0].has_unresolved_dml_selection());
        assert_eq!(
            vec_plans[0].cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );
        assert!(matches!(
            &vec_plans[0],
            SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
                selection_query: Some(_),
                ..
            })
        ));
    }

    #[test]
    fn issue_538_with_cte_dml_plans_and_inlines_selection() {
        let catalog = multi_engine_catalog();
        let with_from = plan_sql(
            "WITH s AS (SELECT id FROM strict_t ORDER BY id LIMIT 1) UPDATE strict_t SET v = 6 FROM s WHERE strict_t.id = s.id",
            &catalog,
        )
        .expect("WITH ... UPDATE ... FROM plans");
        assert!(matches!(
            &with_from[0],
            SqlPlan::Cte(CtePlan { outer, .. }) if matches!(outer.as_ref(), SqlPlan::UpdateFrom { .. })
        ));

        let with_subq = plan_sql(
            "WITH s AS (SELECT id FROM pick ORDER BY id LIMIT 1) DELETE FROM col_t WHERE id IN (SELECT id FROM s)",
            &catalog,
        )
        .expect("WITH ... DELETE ... IN cte plans");
        assert!(with_subq[0].has_unresolved_dml_selection());
        assert_eq!(
            with_subq[0].cache_eligibility(),
            PlanCacheEligibility::DataDependent
        );

        let SqlPlan::Cte(CtePlan { definitions, outer }) = &with_subq[0] else {
            panic!("expected Cte plan");
        };
        let inlined = inline_cte(outer, &definitions[0].0, &definitions[0].1);
        let SqlPlan::Delete {
            selection_query: Some(sel),
            ..
        } = inlined
        else {
            panic!("expected Delete");
        };
        assert!(
            format!("{:?}", sel.query).contains("collection: \"pick\""),
            "CTE definition must be carried into selection_query: {:?}",
            sel.query
        );

        let outer_limit_err = plan_sql(
            "WITH s AS (SELECT id FROM pick) UPDATE strict_t SET v = 1 ORDER BY id",
            &catalog,
        )
        .expect_err("outer ORDER BY on WITH ... UPDATE must fail");
        assert!(matches!(
            outer_limit_err,
            SqlError::Unsupported { .. } | SqlError::Parse { .. }
        ));

        let cte_body_dml_err =
            plan_sql("WITH s AS (DELETE FROM strict_t) SELECT * FROM s", &catalog)
                .expect_err("data-modifying CTE body must fail");
        assert!(matches!(cte_body_dml_err, SqlError::Unsupported { .. }));
    }
}
