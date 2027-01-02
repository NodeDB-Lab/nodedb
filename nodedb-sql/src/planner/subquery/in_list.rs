// SPDX-License-Identifier: Apache-2.0

//! `IN (SELECT ...)` and `NOT IN (SELECT ...)` lowered to semi / anti joins.

use sqlparser::ast::{self, Expr, SetExpr, VisitMut, VisitorMut};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::parser::normalize::{SCHEMA_QUALIFIED_MSG, normalize_ident};
use crate::resolver::columns::TableScope;
use crate::types::*;

use super::correlate::SubqueryForm;
use super::extract::SubqueryJoin;
use super::in_correlated::{CorrelatedIn, CorrelatedInLhs};
use super::quantified::{
    convert_lhs_expr, plan_aliased_subquery, quantified_condition, scalar_comparison_for,
};
use super::scalar::qualified_side;

/// `x IN (SELECT <aggregate> ...)` as `x = (SELECT <aggregate> ...)`, and
/// `NOT IN` as `<>`, when the subquery is an aggregate with no GROUP BY.
pub(super) fn scalar_comparison(
    outer_expr: &Expr,
    subquery: &ast::Query,
    negated: bool,
    functions: &FunctionRegistry,
) -> Option<Expr> {
    let op = if negated {
        ast::BinaryOperator::NotEq
    } else {
        ast::BinaryOperator::Eq
    };
    scalar_comparison_for(outer_expr, subquery, op, negated, functions)
}

/// Inputs for planning an equi-equivalent subquery predicate (`IN` / `NOT IN`,
/// `= ANY` / `= SOME`, or `<> ALL`).
pub(super) struct EquiSubquery<'a> {
    pub outer_expr: &'a Expr,
    pub subquery: &'a ast::Query,
    pub negated: bool,
    pub in_index: usize,
    pub form: SubqueryForm,
    pub outer: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

/// Try to plan `expr IN (SELECT ...)` / `expr NOT IN (SELECT ...)` as a semi/anti join.
#[allow(clippy::too_many_arguments)]
pub(super) fn try_plan_in_subquery(
    outer_expr: &Expr,
    subquery: &ast::Query,
    negated: bool,
    in_index: usize,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<SubqueryJoin>> {
    try_plan_equi_subquery(EquiSubquery {
        outer_expr,
        subquery,
        negated,
        in_index,
        form: SubqueryForm::In,
        outer,
        catalog,
        functions,
        temporal,
    })
    .map(Some)
}

/// Plan `IN`, `NOT IN`, `= ANY`, `= SOME`, or `<> ALL` as a semi or null-aware
/// anti join.
///
/// Bare or parenthesized column operands take the equi-join fast path; general
/// scalar expressions evaluate the residual condition per merged row.
pub(super) fn try_plan_equi_subquery(args: EquiSubquery<'_>) -> Result<SubqueryJoin> {
    let EquiSubquery {
        outer_expr,
        subquery,
        negated,
        in_index,
        form,
        outer,
        catalog,
        functions,
        temporal,
    } = args;
    let op = if negated { BinaryOp::Ne } else { BinaryOp::Eq };
    // `NOT IN` negates the `=` operator. `<> ALL` runs the `<>` operator.
    let symbol = match (negated, form) {
        (true, SubqueryForm::In) | (false, _) => "=",
        (true, _) => "<>",
    };
    crate::planner::compare_type::refuse_unlike_subquery(
        symbol, outer_expr, subquery, outer, catalog, functions, temporal,
    )?;

    if let Some((outer_col, outer_qualifier)) = outer_operand(outer_expr, outer)? {
        let outer_field =
            crate::planner::select::qualified_name(outer_qualifier.as_deref(), &outer_col);

        if let Some(join) = super::in_correlated::try_plan_correlated_in(CorrelatedIn {
            subquery,
            op,
            all: negated,
            form,
            in_index,
            lhs: CorrelatedInLhs::Column {
                outer_col: &outer_col,
                outer_field: &outer_field,
            },
            outer,
            catalog,
            functions,
            temporal,
        })? {
            return Ok(join);
        }

        if let Some(inner_col) = try_single_projected_column(subquery)? {
            let inner_plan =
                crate::planner::select::plan_query(subquery, catalog, functions, temporal)?;
            return Ok(SubqueryJoin {
                on: vec![(outer_col, inner_col)],
                outer_fields: vec![outer_field],
                inner_plan,
                join_type: if negated {
                    JoinType::AntiNullAware
                } else {
                    JoinType::Semi
                },
                condition: None,
            });
        }

        let rhs = plan_aliased_subquery(subquery, in_index, catalog, functions, temporal, form)?;
        return Ok(SubqueryJoin {
            on: vec![(outer_col, rhs.value_key)],
            outer_fields: vec![outer_field],
            inner_plan: qualified_side(&rhs.qualifier, rhs.inner_plan),
            join_type: if negated {
                JoinType::AntiNullAware
            } else {
                JoinType::Semi
            },
            condition: None,
        });
    }

    let lhs_expr = convert_lhs_expr(outer_expr, outer, catalog, form.label())?;

    if let Some(join) = super::in_correlated::try_plan_correlated_in(CorrelatedIn {
        subquery,
        op,
        all: negated,
        form,
        in_index,
        lhs: CorrelatedInLhs::Expr(&lhs_expr),
        outer,
        catalog,
        functions,
        temporal,
    })? {
        return Ok(join);
    }

    let rhs = plan_aliased_subquery(subquery, in_index, catalog, functions, temporal, form)?;
    let rhs_ref = SqlExpr::Column {
        table: Some(rhs.qualifier.clone()),
        name: rhs.value_key,
    };

    Ok(SubqueryJoin {
        on: Vec::new(),
        outer_fields: Vec::new(),
        inner_plan: qualified_side(&rhs.qualifier, rhs.inner_plan),
        join_type: if negated {
            JoinType::Anti
        } else {
            JoinType::Semi
        },
        condition: Some(quantified_condition(lhs_expr, op, negated, rhs_ref)),
    })
}

/// Isolate inner scans whose physical operators keep unprojected columns so raw
/// fields never leak into merged join rows under `with_bare_names`.
pub(super) fn isolate_working_columns(inner_plan: SqlPlan, working_cols: &[String]) -> SqlPlan {
    if !may_emit_extra_fields(&inner_plan) {
        return inner_plan;
    }
    SqlPlan::Subquery {
        input: Box::new(inner_plan),
        filters: Vec::new(),
        projection: working_cols
            .iter()
            .map(|col| Projection::Column(col.clone()))
            .collect(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    }
}

fn may_emit_extra_fields(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Scan { engine, .. } => matches!(
            engine,
            EngineType::KeyValue
                | EngineType::Timeseries
                | EngineType::Columnar
                | EngineType::Spatial
        ),
        SqlPlan::PointGet { .. }
        | SqlPlan::TimeseriesScan(_)
        | SqlPlan::DocumentIndexLookup(_)
        | SqlPlan::RangeScan(_)
        | SqlPlan::SpatialScan { .. } => true,
        SqlPlan::Cte(cte) => may_emit_extra_fields(&cte.outer),
        SqlPlan::Subquery { input, .. } => may_emit_extra_fields(input),
        SqlPlan::Union { inputs, .. } => inputs.iter().any(may_emit_extra_fields),
        SqlPlan::Intersect { left, right, .. } | SqlPlan::Except { left, right, .. } => {
            may_emit_extra_fields(left) || may_emit_extra_fields(right)
        }
        SqlPlan::Join { left, right, .. } => {
            may_emit_extra_fields(left) || may_emit_extra_fields(right)
        }
        SqlPlan::ConstantResult { .. }
        | SqlPlan::Insert(_)
        | SqlPlan::KvInsert(_)
        | SqlPlan::Upsert(_)
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::TimeseriesIngest(_)
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch(_)
        | SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. }
        | SqlPlan::CreateArray(_)
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray(_)
        | SqlPlan::InsertArray(_)
        | SqlPlan::DeleteArray(_)
        | SqlPlan::ArraySlice(_)
        | SqlPlan::ArrayAgg(_)
        | SqlPlan::ArrayElementwise(_)
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::Merge(_)
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::RecursiveValue(_)
        | SqlPlan::LateralTopK(_)
        | SqlPlan::LateralLoop(_)
        | SqlPlan::VectorPrimaryInsert(_)
        | SqlPlan::VectorPrimaryDelete(_)
        | SqlPlan::VectorPrimaryUpdate(_)
        | SqlPlan::VectorPrimaryTruncate(_) => false,
    }
}

/// The outer column of an IN predicate and the qualifier the outer rows key
/// it by. `None` for an operand that is no column reference, and for a
/// column a `FULL JOIN ... USING` merged: its value is a `COALESCE` of both
/// sides, which the expression path builds.
///
/// Unwraps parenthesized identifiers (`(id)`, `((id))`, `(pz.id)`) so they
/// take the same equi-join fast path as bare column references.
fn outer_operand(
    mut outer_expr: &Expr,
    outer: &TableScope,
) -> Result<Option<(String, Option<String>)>> {
    while let Expr::Nested(inner) = outer_expr {
        outer_expr = inner;
    }
    match outer_expr {
        Expr::Identifier(ident) => {
            let col = normalize_ident(ident);
            outer.check_name(None, &col)?;
            if outer.using_coalesce_qualifiers(&col).is_some() {
                return Ok(None);
            }
            let qualifier = outer.bare_column_qualifier(&col)?;
            Ok(Some((col, qualifier)))
        }
        Expr::CompoundIdentifier(parts) if parts.len() >= 3 => {
            let qualified: String = parts
                .iter()
                .map(normalize_ident)
                .collect::<Vec<_>>()
                .join(".");
            Err(SqlError::Unsupported {
                detail: format!(
                    "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
                ),
            })
        }
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let qualifier = normalize_ident(&parts[0]);
            let col = normalize_ident(&parts[1]);
            outer.check_name(Some(&qualifier), &col)?;
            let row_qualifier = outer.qualified_column_qualifier(&qualifier);
            Ok(Some((col, row_qualifier)))
        }
        _ => Ok(None),
    }
}

/// Extract the single bare/qualified column name from a simple SELECT subquery,
/// or `None` when the single projected item is an expression or set operation
/// that must be aliased explicitly.
fn try_single_projected_column(query: &ast::Query) -> Result<Option<String>> {
    let SetExpr::Select(select) = &*query.body else {
        return Ok(None);
    };

    if select.projection.len() != 1 {
        return Err(SqlError::Unsupported {
            detail: format!(
                "subquery must select exactly 1 column, got {}",
                select.projection.len()
            ),
        });
    }

    match &select.projection[0] {
        ast::SelectItem::UnnamedExpr(expr) => match expr {
            Expr::Identifier(ident) => Ok(Some(normalize_ident(ident))),
            Expr::CompoundIdentifier(parts) if parts.len() >= 3 => {
                let qualified: String = parts
                    .iter()
                    .map(normalize_ident)
                    .collect::<Vec<_>>()
                    .join(".");
                Err(SqlError::Unsupported {
                    detail: format!(
                        "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
                    ),
                })
            }
            Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
                Ok(Some(normalize_ident(&parts[1])))
            }
            _ => Ok(None),
        },
        ast::SelectItem::ExprWithAlias { alias, .. } => Ok(Some(normalize_ident(alias))),
        _ => Err(SqlError::Unsupported {
            detail: "subquery projection must be a column reference".into(),
        }),
    }
}

/// Alias the single projected item of `subquery` to `value_key`.
///
/// The ORDER BY of a set operation reads output columns, so a key that names
/// the item's output column reads `value_key`. The ORDER BY of a SELECT reads
/// source columns too, so a key that names the item's alias reads the item.
pub(super) fn alias_in_item(
    subquery: &ast::Query,
    value_key: &str,
    form: SubqueryForm,
) -> Result<ast::Query> {
    let mut aliased = subquery.clone();
    if let Some((old_alias, value_expr)) =
        alias_set_expr(aliased.body.as_mut(), value_key, true, form)?
        && let Some(order_by) = aliased.order_by.as_mut()
    {
        let value_column = Expr::Identifier(ast::Ident::with_quote('"', value_key));
        if matches!(subquery.body.as_ref(), SetExpr::SetOperation { .. }) {
            if let Some(name) = old_alias.or_else(|| column_output_name(&value_expr)) {
                replace_alias_in_order_by(order_by, &name, &value_column);
            }
        } else if let Some(alias) = old_alias {
            let replacement = if matches!(value_expr, Expr::Value(_)) {
                value_column
            } else {
                value_expr
            };
            replace_alias_in_order_by(order_by, &alias, &replacement);
        }
    }
    Ok(aliased)
}

/// The output name of an unaliased column item.
fn column_output_name(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Identifier(ident) => Some(normalize_ident(ident)),
        Expr::CompoundIdentifier(parts) => parts.last().map(normalize_ident),
        _ => None,
    }
}

fn alias_set_expr(
    body: &mut SetExpr,
    value_key: &str,
    rename_leftmost: bool,
    form: SubqueryForm,
) -> Result<Option<(Option<String>, Expr)>> {
    match body {
        SetExpr::Select(select) => {
            let [item] = select.projection.as_mut_slice() else {
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "subquery must select exactly 1 column, got {}",
                        select.projection.len()
                    ),
                });
            };
            let (expr, old_alias) = match item {
                ast::SelectItem::UnnamedExpr(expr) => (expr.clone(), None),
                ast::SelectItem::ExprWithAlias { expr, alias } => {
                    (expr.clone(), Some(normalize_ident(alias)))
                }
                ast::SelectItem::ExprWithAliases { .. }
                | ast::SelectItem::QualifiedWildcard(..)
                | ast::SelectItem::Wildcard(_) => {
                    return Err(SqlError::Unsupported {
                        detail: "subquery projection must be a scalar expression".into(),
                    });
                }
            };
            if let Expr::CompoundIdentifier(parts) = &expr
                && parts.len() >= 3
            {
                let qualified: String = parts
                    .iter()
                    .map(normalize_ident)
                    .collect::<Vec<_>>()
                    .join(".");
                return Err(SqlError::Unsupported {
                    detail: format!(
                        "schema-qualified column reference '{qualified}': {SCHEMA_QUALIFIED_MSG}"
                    ),
                });
            }
            if rename_leftmost {
                *item = ast::SelectItem::ExprWithAlias {
                    expr: expr.clone(),
                    alias: ast::Ident::with_quote('"', value_key),
                };
            }
            Ok(Some((old_alias, expr)))
        }
        SetExpr::SetOperation { left, right, .. } => {
            let left_res = alias_set_expr(left, value_key, rename_leftmost, form)?;
            let _ = alias_set_expr(right, value_key, false, form)?;
            Ok(left_res)
        }
        SetExpr::Query(inner) => {
            alias_set_expr(inner.body.as_mut(), value_key, rename_leftmost, form)
        }
        _ => Err(SqlError::Unsupported {
            detail: format!(
                "subquery in {} must be a SELECT or set operation",
                form.label()
            ),
        }),
    }
}

fn replace_alias_in_order_by(order_by: &mut ast::OrderBy, old_alias: &str, replacement: &Expr) {
    struct AliasRewriter<'a> {
        old_alias: &'a str,
        replacement: &'a Expr,
    }
    impl VisitorMut for AliasRewriter<'_> {
        type Break = ();
        fn pre_visit_query(&mut self, _query: &mut ast::Query) -> std::ops::ControlFlow<()> {
            std::ops::ControlFlow::Continue(())
        }
        fn pre_visit_expr(&mut self, expr: &mut Expr) -> std::ops::ControlFlow<()> {
            if let Expr::Identifier(ident) = expr
                && normalize_ident(ident) == self.old_alias
            {
                *expr = self.replacement.clone();
            }
            std::ops::ControlFlow::Continue(())
        }
    }
    if let ast::OrderByKind::Expressions(exprs) = &mut order_by.kind {
        let mut rewriter = AliasRewriter {
            old_alias,
            replacement,
        };
        for item in exprs {
            let _ = item.expr.visit(&mut rewriter);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::valid_time::test_catalog::{Catalog, collection, plan};

    fn strict_catalog() -> Catalog {
        Catalog(vec![
            collection("pz", EngineType::DocumentStrict, false),
            collection("rhs", EngineType::DocumentStrict, false),
        ])
    }

    fn text_col(name: &str, is_pk: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::String,
            nullable: !is_pk,
            is_primary_key: is_pk,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn int_col(name: &str) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type: SqlDataType::Int64,
            nullable: true,
            is_primary_key: false,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn text_collection(name: &str, engine: EngineType) -> CollectionInfo {
        CollectionInfo {
            name: name.to_string(),
            engine,
            columns: vec![text_col("id", true), int_col("n")],
            primary_key: Some("id".to_string()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: CollectionInfo::open_schema_for(engine),
            text_indexes: None,
            vector_indexes: None,
        }
    }

    /// The value key renames the first branch's column, and the set
    /// operation's ORDER BY follows it.
    #[test]
    fn a_set_operation_tail_under_in_reads_the_value_key() {
        let cat = strict_catalog();
        for sql in [
            "SELECT id FROM pz WHERE v IN \
             (SELECT v FROM rhs UNION SELECT v FROM pz ORDER BY v LIMIT 1)",
            "SELECT id FROM pz WHERE v > ALL \
             (SELECT v AS x FROM rhs UNION SELECT v FROM pz ORDER BY x LIMIT 1)",
        ] {
            let rendered = format!("{:?}", plan(sql, &cat).expect(sql));
            assert!(rendered.contains("set_column:1:"), "{sql}: {rendered}");
            assert!(rendered.contains("limit: Some(1)"), "{sql}: {rendered}");
        }
    }

    #[test]
    fn parenthesized_column_lhs_uses_equi_join_fast_path() {
        let cat = strict_catalog();
        for (sql, expected_join, expected_on) in [
            (
                "SELECT id FROM pz WHERE (id) IN (SELECT id FROM rhs)",
                JoinType::Semi,
                vec![("id".to_string(), "id".to_string())],
            ),
            (
                r#"SELECT id FROM pz WHERE ("id") IN (SELECT id FROM rhs)"#,
                JoinType::Semi,
                vec![("id".to_string(), "id".to_string())],
            ),
            (
                "SELECT id FROM pz WHERE ((id)) IN (SELECT id FROM rhs)",
                JoinType::Semi,
                vec![("id".to_string(), "id".to_string())],
            ),
            (
                "SELECT id FROM pz WHERE (pz.id) IN (SELECT id FROM rhs)",
                JoinType::Semi,
                vec![("id".to_string(), "id".to_string())],
            ),
            (
                "SELECT id FROM pz WHERE (id) NOT IN (SELECT id FROM rhs)",
                JoinType::AntiNullAware,
                vec![("id".to_string(), "id".to_string())],
            ),
        ] {
            let planned = plan(sql, &cat).expect(sql);
            let SqlPlan::Join {
                join_type,
                on,
                condition,
                ..
            } = planned
            else {
                panic!("{sql}: expected Join, got {planned:?}");
            };
            assert_eq!(join_type, expected_join, "{sql}");
            assert_eq!(on, expected_on, "{sql}");
            assert!(condition.is_none(), "{sql}");
        }
    }

    #[test]
    fn scalar_expression_lhs_plans_semi_and_3vl_anti_joins() {
        let cat = Catalog(vec![
            text_collection("t", EngineType::DocumentStrict),
            text_collection("s", EngineType::DocumentStrict),
        ]);
        for sql in [
            "SELECT id FROM t WHERE n + 0 IN (SELECT n FROM s)",
            "SELECT id FROM t WHERE lower(id) IN (SELECT lower(id) FROM s)",
            "SELECT id FROM t WHERE 'a' IN (SELECT id FROM s)",
        ] {
            let planned = plan(sql, &cat).expect(sql);
            let SqlPlan::Join {
                join_type,
                on,
                condition:
                    Some(SqlExpr::BinaryOp {
                        op: BinaryOp::Eq, ..
                    }),
                ..
            } = planned
            else {
                panic!("{sql}: expected Semi Join with Eq condition, got {planned:?}");
            };
            assert_eq!(join_type, JoinType::Semi, "{sql}");
            assert!(on.is_empty(), "{sql}");
        }

        for sql in [
            "SELECT id FROM t WHERE n + 0 NOT IN (SELECT n FROM s)",
            "SELECT id FROM t WHERE lower(id) NOT IN (SELECT lower(id) FROM s)",
        ] {
            let planned = plan(sql, &cat).expect(sql);
            let SqlPlan::Join {
                join_type,
                on,
                condition: Some(SqlExpr::Case { .. }),
                ..
            } = planned
            else {
                panic!("{sql}: expected Anti Join with Case condition, got {planned:?}");
            };
            assert_eq!(join_type, JoinType::Anti, "{sql}");
            assert!(on.is_empty(), "{sql}");
        }
    }

    #[test]
    fn correlated_expr_lhs_plans_across_engines_and_dml() {
        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            let cat = Catalog(vec![
                text_collection("t", engine),
                text_collection("s", engine),
            ]);

            let sel = plan(
                "SELECT id FROM t WHERE n + 1 IN (SELECT s.n FROM s WHERE s.id = t.id)",
                &cat,
            )
            .expect("correlated IN");
            let SqlPlan::Join {
                join_type,
                on,
                condition:
                    Some(SqlExpr::BinaryOp {
                        op: BinaryOp::Eq, ..
                    }),
                right,
                ..
            } = sel
            else {
                panic!("expected correlated Semi join, got {sel:?}");
            };
            assert_eq!(join_type, JoinType::Semi);
            assert_eq!(on.len(), 1);
            if matches!(engine, EngineType::KeyValue) {
                assert!(
                    format!("{right:?}").contains("Subquery"),
                    "KV inner side should isolate working columns"
                );
            }

            let upd = plan(
                "UPDATE t SET n = 9 WHERE lower(id) IN (SELECT id FROM s)",
                &cat,
            )
            .expect("UPDATE IN");
            assert!(matches!(
                upd,
                SqlPlan::Update {
                    selection_query: Some(_),
                    ..
                }
            ));

            let del = plan("DELETE FROM t WHERE n + 0 NOT IN (SELECT n FROM s)", &cat)
                .expect("DELETE NOT IN");
            assert!(matches!(
                del,
                SqlPlan::Delete {
                    selection_query: Some(_),
                    ..
                }
            ));

            let paren_upd = plan(
                "UPDATE t SET n = 7 WHERE ((id)) IN (SELECT id FROM s)",
                &cat,
            )
            .expect("UPDATE ((id)) IN");
            let SqlPlan::Update {
                selection_query: Some(sel_q),
                ..
            } = paren_upd
            else {
                panic!("expected UPDATE selection_query");
            };
            assert!(matches!(*sel_q.query, SqlPlan::Join { .. }));
        }
    }

    #[test]
    fn expr_lhs_rejects_nested_subquery_and_unknown_column() {
        let cat = Catalog(vec![text_collection("t", EngineType::DocumentStrict)]);
        let nested = plan(
            "SELECT id FROM t WHERE (SELECT id FROM t LIMIT 1) IN (SELECT id FROM t)",
            &cat,
        );
        assert!(
            matches!(nested, Err(SqlError::FeatureNotSupported { .. })),
            "{nested:?}"
        );

        let missing = plan("SELECT id FROM t WHERE nope + 1 IN (SELECT n FROM t)", &cat);
        assert!(
            matches!(missing, Err(SqlError::UnknownColumn { .. })),
            "{missing:?}"
        );
    }
}
