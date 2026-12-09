// SPDX-License-Identifier: Apache-2.0

//! Quantified comparisons over a subquery: `<expr> <op> ANY|SOME|ALL (SELECT ...)`
//! and negated `NOT (<expr> <op> ANY|SOME|ALL (SELECT ...))`.
//!
//! Lowering strategy:
//! - Non-subquery operands (`ANY (ARRAY[...])`, `ALL ($1)`, etc.) are left
//!   untouched so [`crate::resolver::expr`] lowers them directly.
//! - Ungrouped aggregate subqueries rewrite to a scalar comparison (`=`, `<>`,
//!   `<`, `<=`, `>`, `>=`) except `ALL` with `HAVING` or a row bound (where
//!   empty means `TRUE`).
//! - `= ANY` / `= SOME` and `<> ALL` delegate to `try_plan_equi_subquery` so
//!   bare/parenthesized column operands keep the equi-join fast path (`Semi` /
//!   `AntiNullAware` / `AntiNullAwareCorrelated`).
//! - General `<op> ANY` / `<op> SOME` lowers to a `Semi` join with residual
//!   condition `lhs <op> rhs`; general `<op> ALL` lowers to an `Anti` join
//!   with 3-valued condition `CASE WHEN lhs <op> rhs THEN false ELSE true END`
//!   so an empty subquery keeps every outer row (even when `lhs` is NULL)
//!   while any FALSE or UNKNOWN match excludes it.

use sqlparser::ast::{self, BinaryOperator, Expr, SetExpr, UnaryOperator};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::binary_ops::convert_binary_op;
use crate::types::{BinaryOp, JoinType, SqlCatalog, SqlExpr, SqlPlan, SqlValue};

use super::correlate::SubqueryForm;
use super::correlated_side::{is_ungrouped_aggregate, single_item};
use super::extract::SubqueryJoin;
use super::in_correlated::{
    CorrelatedIn, CorrelatedInLhs, in_side_qualifier, in_value_key, try_plan_correlated_in,
};
use super::in_list::{
    EquiSubquery, alias_in_item, isolate_working_columns, try_plan_equi_subquery,
};
use super::scalar::qualified_side;

/// Supported comparison operators for quantified subquery comparisons.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    fn from_binary_op(op: BinaryOp) -> Option<Self> {
        match op {
            BinaryOp::Eq => Some(Self::Eq),
            BinaryOp::Ne => Some(Self::Ne),
            BinaryOp::Lt => Some(Self::Lt),
            BinaryOp::Le => Some(Self::Le),
            BinaryOp::Gt => Some(Self::Gt),
            BinaryOp::Ge => Some(Self::Ge),
            _ => None,
        }
    }

    fn negate(self) -> Self {
        match self {
            Self::Eq => Self::Ne,
            Self::Ne => Self::Eq,
            Self::Lt => Self::Ge,
            Self::Le => Self::Gt,
            Self::Gt => Self::Le,
            Self::Ge => Self::Lt,
        }
    }

    fn to_binary_op(self) -> BinaryOp {
        match self {
            Self::Eq => BinaryOp::Eq,
            Self::Ne => BinaryOp::Ne,
            Self::Lt => BinaryOp::Lt,
            Self::Le => BinaryOp::Le,
            Self::Gt => BinaryOp::Gt,
            Self::Ge => BinaryOp::Ge,
        }
    }

    fn to_ast_op(self) -> BinaryOperator {
        match self {
            Self::Eq => BinaryOperator::Eq,
            Self::Ne => BinaryOperator::NotEq,
            Self::Lt => BinaryOperator::Lt,
            Self::Le => BinaryOperator::LtEq,
            Self::Gt => BinaryOperator::Gt,
            Self::Ge => BinaryOperator::GtEq,
        }
    }
}

/// Output of planning and isolating an uncorrelated subquery's single value.
pub(super) struct AliasedSubquery {
    pub qualifier: String,
    pub value_key: String,
    pub inner_plan: SqlPlan,
}

/// A quantified subquery predicate extracted from a WHERE expression.
pub(super) struct QuantifiedSubquery<'a> {
    left: &'a Expr,
    cmp: CmpOp,
    all: bool,
    form: SubqueryForm,
    subquery: &'a ast::Query,
}

/// Inputs for planning a quantified subquery predicate.
pub(super) struct QuantifiedQuery<'a> {
    pub quantified: QuantifiedSubquery<'a>,
    pub outer: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

/// Result of lowering a quantified subquery predicate.
pub(super) enum QuantifiedPlan {
    Joined(Box<SubqueryJoin>),
    Rewritten(Box<Expr>),
}

/// Unwrap parenthesized wrappers around `Expr::Subquery`, returning `None` for
/// any non-subquery operand (`ARRAY[...]`, parameter, text literal, etc.).
pub(super) fn unwrap_subquery(mut expr: &Expr) -> Option<&ast::Query> {
    while let Expr::Nested(inner) = expr {
        expr = inner;
    }
    match expr {
        Expr::Subquery(subquery) => Some(subquery.as_ref()),
        _ => None,
    }
}

/// Inspect `expr` for `<left> <op> ANY|SOME|ALL (SELECT ...)` or `NOT (...)`
/// wrapping one.
///
/// Returns `Ok(None)` when `expr` is not a quantified subquery predicate (for
/// example `ANY (ARRAY[...])` or a plain `NOT`), leaving it untouched for the
/// normal expression resolver.
pub(super) fn extract_quantified_subquery(expr: &Expr) -> Result<Option<QuantifiedSubquery<'_>>> {
    let mut inner = expr;
    let mut negated = false;
    loop {
        match inner {
            Expr::Nested(nested) => inner = nested,
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr: operand,
            } => {
                negated = !negated;
                inner = operand;
            }
            _ => break,
        }
    }

    let (left, compare_op, right, mut all, form) = match inner {
        Expr::AnyOp {
            left,
            compare_op,
            right,
            is_some,
        } => (
            left.as_ref(),
            compare_op,
            right.as_ref(),
            false,
            if *is_some {
                SubqueryForm::Some
            } else {
                SubqueryForm::Any
            },
        ),
        Expr::AllOp {
            left,
            compare_op,
            right,
        } => (
            left.as_ref(),
            compare_op,
            right.as_ref(),
            true,
            SubqueryForm::All,
        ),
        _ => return Ok(None),
    };

    let Some(subquery) = unwrap_subquery(right) else {
        return Ok(None);
    };

    let converted = convert_binary_op(compare_op)?;
    let Some(mut cmp) = CmpOp::from_binary_op(converted) else {
        return Err(SqlError::Unsupported {
            detail: format!("{} operator requires a comparison operator", form.label()),
        });
    };

    if negated {
        all = !all;
        cmp = cmp.negate();
    }

    Ok(Some(QuantifiedSubquery {
        left,
        cmp,
        all,
        form,
        subquery,
    }))
}

/// Plan an extracted quantified subquery predicate as a join or scalar rewrite.
pub(super) fn plan_quantified_subquery(
    args: QuantifiedQuery<'_>,
    in_count: &mut usize,
) -> Result<QuantifiedPlan> {
    let QuantifiedQuery {
        quantified,
        outer,
        catalog,
        functions,
        temporal,
    } = args;

    if crate::planner::lateral::predicate_walk::holds_subquery(quantified.left) {
        return Err(SqlError::FeatureNotSupported {
            detail: format!(
                "subquery inside the left-hand expression of {} is not supported",
                quantified.form.label()
            ),
        });
    }

    super::quantified_type_guard::reject_scalar_over_array_or_vector(
        quantified.left,
        quantified.form,
        quantified.subquery,
        outer,
        catalog,
        functions,
        temporal,
    )?;

    if let Some(comparison) = scalar_comparison_for(
        quantified.left,
        quantified.subquery,
        quantified.cmp.to_ast_op(),
        quantified.all,
        functions,
    ) {
        return Ok(QuantifiedPlan::Rewritten(Box::new(comparison)));
    }

    let in_index = *in_count;
    *in_count += 1;
    let op = quantified.cmp.to_binary_op();

    if (op == BinaryOp::Eq && !quantified.all) || (op == BinaryOp::Ne && quantified.all) {
        return try_plan_equi_subquery(EquiSubquery {
            outer_expr: quantified.left,
            subquery: quantified.subquery,
            negated: quantified.all,
            in_index,
            form: quantified.form,
            outer,
            catalog,
            functions,
            temporal,
        })
        .map(|join| QuantifiedPlan::Joined(Box::new(join)));
    }

    let lhs_expr = convert_lhs_expr(quantified.left, outer, catalog, quantified.form.label())?;

    if let Some(join) = try_plan_correlated_in(CorrelatedIn {
        subquery: quantified.subquery,
        op,
        all: quantified.all,
        form: quantified.form,
        in_index,
        lhs: CorrelatedInLhs::Expr(&lhs_expr),
        outer,
        catalog,
        functions,
        temporal,
    })? {
        return Ok(QuantifiedPlan::Joined(Box::new(join)));
    }

    let rhs = plan_aliased_subquery(
        quantified.subquery,
        in_index,
        catalog,
        functions,
        temporal,
        quantified.form,
    )?;
    let rhs_ref = SqlExpr::Column {
        table: Some(rhs.qualifier.clone()),
        name: rhs.value_key,
    };

    Ok(QuantifiedPlan::Joined(Box::new(SubqueryJoin {
        on: Vec::new(),
        outer_fields: Vec::new(),
        inner_plan: qualified_side(&rhs.qualifier, rhs.inner_plan),
        join_type: if quantified.all {
            JoinType::Anti
        } else {
            JoinType::Semi
        },
        condition: Some(quantified_condition(lhs_expr, op, quantified.all, rhs_ref)),
    })))
}

/// `x <op> ANY|ALL (SELECT <aggregate> ...)` as `x <op> (SELECT <aggregate> ...)`
/// when the subquery is an aggregate with no GROUP BY.
///
/// Such a subquery yields one row, so the comparison matches SQL NULL and
/// non-NULL rules. Having `HAVING` or a row bound can leave the subquery
/// empty: `ANY` is false when empty (so NULL still drops it), while `ALL` is
/// true when empty (so `ALL` keeps its anti join there).
pub(super) fn scalar_comparison_for(
    outer_expr: &Expr,
    subquery: &ast::Query,
    op: BinaryOperator,
    all: bool,
    functions: &FunctionRegistry,
) -> Option<Expr> {
    let SetExpr::Select(select) = subquery.body.as_ref() else {
        return None;
    };
    if !is_ungrouped_aggregate(select, functions) || single_item(select).is_none() {
        return None;
    }
    let may_be_empty =
        select.having.is_some() || subquery.limit_clause.is_some() || subquery.fetch.is_some();
    if all && may_be_empty {
        return None;
    }
    Some(Expr::BinaryOp {
        left: Box::new(outer_expr.clone()),
        op,
        right: Box::new(Expr::Subquery(Box::new(subquery.clone()))),
    })
}

/// Convert the left-hand scalar expression of an `IN` or quantified subquery,
/// rejecting nested subqueries and resolving session-dependent calls.
pub(super) fn convert_lhs_expr(
    outer_expr: &Expr,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    label: &str,
) -> Result<SqlExpr> {
    if crate::planner::lateral::predicate_walk::holds_subquery(outer_expr) {
        return Err(SqlError::FeatureNotSupported {
            detail: format!("subquery inside the left-hand expression of {label} is not supported"),
        });
    }
    let mut lhs_expr =
        crate::resolver::expr::convert_expr(outer_expr, &ColumnScope::Relations(outer))?;
    if crate::planner::session_substitute::resolve_session_expr(
        &mut lhs_expr,
        &catalog.session_context(),
        &catalog.crs_context(),
    ) {
        catalog.mark_session_dependent();
    }
    Ok(lhs_expr)
}

/// Alias `subquery`'s single item to `value_key`, plan it, and isolate its
/// working columns so unrequested stored fields never leak into merged rows.
pub(super) fn plan_aliased_subquery(
    subquery: &ast::Query,
    in_index: usize,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
    form: SubqueryForm,
) -> Result<AliasedSubquery> {
    let value_key = in_value_key();
    let qualifier = in_side_qualifier(in_index, subquery);
    let aliased = alias_in_item(subquery, &value_key, form)?;
    let inner_plan = crate::planner::select::plan_query(&aliased, catalog, functions, temporal)?;
    let inner_plan = isolate_working_columns(inner_plan, std::slice::from_ref(&value_key));
    Ok(AliasedSubquery {
        qualifier,
        value_key,
        inner_plan,
    })
}

/// Residual ON predicate comparing a scalar LHS against the right value key.
///
/// For `ANY` / `SOME`: `lhs <op> rhs`, kept by `Semi` join when true.
/// For `ALL`: `CASE WHEN lhs <op> rhs THEN false ELSE true END`, rejected by
/// `Anti` join whenever `lhs <op> rhs` is `false` or `UNKNOWN` (NULL on either
/// side or incomparable types), and kept when every inner row produces `true`
/// or the inner group is empty.
pub(super) fn quantified_condition(
    lhs_expr: SqlExpr,
    op: BinaryOp,
    all: bool,
    rhs_ref: SqlExpr,
) -> SqlExpr {
    let cmp = SqlExpr::BinaryOp {
        left: Box::new(lhs_expr),
        op,
        right: Box::new(rhs_ref),
    };
    if !all {
        cmp
    } else {
        SqlExpr::Case {
            operand: None,
            when_then: vec![(cmp, SqlExpr::Literal(SqlValue::Bool(false)))],
            else_expr: Some(Box::new(SqlExpr::Literal(SqlValue::Bool(true)))),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::error::SqlError;
    use crate::types::*;
    use crate::valid_time::test_catalog::{Catalog, plan};

    fn col(name: &str, data_type: SqlDataType, is_primary_key: bool) -> ColumnInfo {
        ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        }
    }

    fn collection(name: &str, engine: EngineType) -> CollectionInfo {
        CollectionInfo {
            name: name.to_string(),
            engine,
            columns: vec![
                col("id", SqlDataType::String, true),
                col("k", SqlDataType::String, false),
                col("n", SqlDataType::Int64, false),
            ],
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

    fn test_catalog(engine: EngineType) -> Catalog {
        Catalog(vec![collection("t", engine), collection("s", engine)])
    }

    #[test]
    fn all_comparison_operators_with_any_some_and_all() {
        let cat = test_catalog(EngineType::DocumentStrict);

        for kw in ["ANY", "SOME"] {
            let eq = plan(
                &format!("SELECT id FROM t WHERE id = {kw} (SELECT id FROM s)"),
                &cat,
            )
            .expect("= ANY");
            assert!(
                matches!(
                    eq,
                    SqlPlan::Join {
                        join_type: JoinType::Semi,
                        ref on,
                        condition: None,
                        ..
                    } if on == &[("id".to_string(), "id".to_string())]
                ),
                "= {kw}: {eq:?}"
            );

            for (sql_op, expected_op) in [
                ("<>", BinaryOp::Ne),
                ("!=", BinaryOp::Ne),
                ("<", BinaryOp::Lt),
                ("<=", BinaryOp::Le),
                (">", BinaryOp::Gt),
                (">=", BinaryOp::Ge),
            ] {
                let sql = format!("SELECT id FROM t WHERE n {sql_op} {kw} (SELECT n FROM s)");
                let planned = plan(&sql, &cat).expect(&sql);
                assert!(
                    matches!(
                        planned,
                        SqlPlan::Join {
                            join_type: JoinType::Semi,
                            ref on,
                            condition: Some(SqlExpr::BinaryOp { op, .. }),
                            ..
                        } if on.is_empty() && op == expected_op
                    ),
                    "{sql}: {planned:?}"
                );
            }
        }

        let ne_all =
            plan("SELECT id FROM t WHERE id <> ALL (SELECT id FROM s)", &cat).expect("<> ALL");
        assert!(
            matches!(
                ne_all,
                SqlPlan::Join {
                    join_type: JoinType::AntiNullAware,
                    ref on,
                    condition: None,
                    ..
                } if on == &[("id".to_string(), "id".to_string())]
            ),
            "{ne_all:?}"
        );

        let bang_eq_all = plan(
            "SELECT id FROM t WHERE n + 0 != ALL (SELECT n FROM s)",
            &cat,
        )
        .expect("!= ALL");
        assert!(
            matches!(
                bang_eq_all,
                SqlPlan::Join {
                    join_type: JoinType::Anti,
                    ref on,
                    condition: Some(SqlExpr::Case { ref when_then, .. }),
                    ..
                } if on.is_empty()
                    && matches!(
                        when_then.as_slice(),
                        [(SqlExpr::BinaryOp { op: BinaryOp::Ne, .. }, _)]
                    )
            ),
            "{bang_eq_all:?}"
        );

        for (sql_op, expected_op) in [
            ("=", BinaryOp::Eq),
            ("<", BinaryOp::Lt),
            ("<=", BinaryOp::Le),
            (">", BinaryOp::Gt),
            (">=", BinaryOp::Ge),
        ] {
            let sql = format!("SELECT id FROM t WHERE n {sql_op} ALL (SELECT n FROM s)");
            let planned = plan(&sql, &cat).expect(&sql);
            assert!(
                matches!(
                    planned,
                    SqlPlan::Join {
                        join_type: JoinType::Anti,
                        ref on,
                        condition: Some(SqlExpr::Case { ref when_then, .. }),
                        ..
                    } if on.is_empty()
                        && matches!(
                            when_then.as_slice(),
                            [(SqlExpr::BinaryOp { op, .. }, _)] if *op == expected_op
                        )
                ),
                "{sql}: {planned:?}"
            );
        }
    }

    #[test]
    fn parenthesized_lhs_and_subquery_plus_arbitrary_scalar_lhs() {
        let cat = test_catalog(EngineType::DocumentStrict);

        let paren = plan(
            "SELECT id FROM t WHERE ((t.id)) = ANY ((SELECT s.id FROM s))",
            &cat,
        )
        .expect("parenthesized = ANY");
        assert!(
            matches!(
                paren,
                SqlPlan::Join {
                    join_type: JoinType::Semi,
                    ref on,
                    condition: None,
                    ..
                } if on == &[("id".to_string(), "id".to_string())]
            ),
            "{paren:?}"
        );

        let expr_lhs = plan(
            "SELECT id FROM t WHERE n + 1 > ANY (SELECT s.n * 2 FROM s) AND lower(id) <> ALL (SELECT lower(id) FROM s)",
            &cat,
        )
        .expect("scalar expr LHS");
        let SqlPlan::Join {
            join_type: outer_jt,
            condition: Some(SqlExpr::Case { .. }),
            left,
            ..
        } = expr_lhs
        else {
            panic!("expected outer Anti join with Case, got {expr_lhs:?}");
        };
        assert_eq!(outer_jt, JoinType::Anti);
        assert!(
            matches!(
                *left,
                SqlPlan::Join {
                    join_type: JoinType::Semi,
                    condition: Some(SqlExpr::BinaryOp {
                        op: BinaryOp::Gt,
                        ..
                    }),
                    ..
                }
            ),
            "expected inner Semi join, got {left:?}"
        );

        let const_lhs =
            plan("SELECT id FROM t WHERE 10 < ALL (SELECT n FROM s)", &cat).expect("const LHS");
        assert!(matches!(
            const_lhs,
            SqlPlan::Join {
                join_type: JoinType::Anti,
                condition: Some(SqlExpr::Case { .. }),
                ..
            }
        ));
    }

    #[test]
    fn negated_quantified_subqueries_flip_via_de_morgan() {
        let cat = test_catalog(EngineType::DocumentStrict);

        let not_eq_any = plan(
            "SELECT id FROM t WHERE NOT (id = ANY (SELECT id FROM s))",
            &cat,
        )
        .expect("NOT (= ANY)");
        assert!(
            matches!(
                not_eq_any,
                SqlPlan::Join {
                    join_type: JoinType::AntiNullAware,
                    condition: None,
                    ..
                }
            ),
            "{not_eq_any:?}"
        );

        let not_ne_all = plan(
            "SELECT id FROM t WHERE NOT (id <> ALL (SELECT id FROM s))",
            &cat,
        )
        .expect("NOT (<> ALL)");
        assert!(
            matches!(
                not_ne_all,
                SqlPlan::Join {
                    join_type: JoinType::Semi,
                    condition: None,
                    ..
                }
            ),
            "{not_ne_all:?}"
        );

        let not_gt_any = plan(
            "SELECT id FROM t WHERE NOT (n > ANY (SELECT n FROM s))",
            &cat,
        )
        .expect("NOT (> ANY)");
        assert!(
            matches!(
                not_gt_any,
                SqlPlan::Join {
                    join_type: JoinType::Anti,
                    condition: Some(SqlExpr::Case { ref when_then, .. }),
                    ..
                } if matches!(
                    when_then.as_slice(),
                    [(SqlExpr::BinaryOp { op: BinaryOp::Le, .. }, _)]
                )
            ),
            "{not_gt_any:?}"
        );

        let not_le_all = plan(
            "SELECT id FROM t WHERE NOT (n <= ALL (SELECT n FROM s))",
            &cat,
        )
        .expect("NOT (<= ALL)");
        assert!(
            matches!(
                not_le_all,
                SqlPlan::Join {
                    join_type: JoinType::Semi,
                    condition: Some(SqlExpr::BinaryOp {
                        op: BinaryOp::Gt,
                        ..
                    }),
                    ..
                }
            ),
            "{not_le_all:?}"
        );

        let double_not = plan(
            "SELECT id FROM t WHERE NOT (NOT (n > ANY (SELECT n FROM s)))",
            &cat,
        )
        .expect("NOT (NOT (> ANY))");
        assert!(
            matches!(
                double_not,
                SqlPlan::Join {
                    join_type: JoinType::Semi,
                    condition: Some(SqlExpr::BinaryOp {
                        op: BinaryOp::Gt,
                        ..
                    }),
                    ..
                }
            ),
            "{double_not:?}"
        );
    }

    #[test]
    fn non_subquery_array_any_and_all_stay_untouched() {
        let cat = test_catalog(EngineType::DocumentStrict);
        for sql in [
            "SELECT id FROM t WHERE n = ANY (ARRAY[1, 2])",
            "SELECT id FROM t WHERE n > ALL (ARRAY[1, 2])",
            "SELECT id FROM t WHERE NOT (n = ANY (ARRAY[1, 2]))",
        ] {
            let planned = plan(sql, &cat).expect(sql);
            assert!(
                matches!(planned, SqlPlan::Scan { .. }),
                "{sql}: expected non-subquery Scan, got {planned:?}"
            );
        }
    }

    #[test]
    fn ungrouped_aggregate_subquery_respects_empty_all_rule() {
        let cat = test_catalog(EngineType::DocumentStrict);

        let agg_any = plan(
            "SELECT id FROM t WHERE n > ANY (SELECT max(n) FROM s)",
            &cat,
        )
        .expect("agg ANY");
        assert!(
            matches!(
                agg_any,
                SqlPlan::Join {
                    join_type: JoinType::ScalarCross,
                    ..
                }
            ),
            "{agg_any:?}"
        );

        let agg_all = plan(
            "SELECT id FROM t WHERE n <= ALL (SELECT count(*) FROM s)",
            &cat,
        )
        .expect("agg ALL");
        assert!(
            matches!(
                agg_all,
                SqlPlan::Join {
                    join_type: JoinType::ScalarCross,
                    ..
                }
            ),
            "{agg_all:?}"
        );

        // HAVING can yield zero rows; ALL over empty must be TRUE (Anti join), not ScalarCross.
        let having_all = plan(
            "SELECT id FROM t WHERE n > ALL (SELECT max(n) FROM s HAVING count(*) > 0)",
            &cat,
        )
        .expect("HAVING ALL");
        assert!(
            matches!(
                having_all,
                SqlPlan::Join {
                    join_type: JoinType::Anti,
                    condition: Some(SqlExpr::Case { .. }),
                    ..
                }
            ),
            "{having_all:?}"
        );

        let not_having_any_col = plan(
            "SELECT id FROM t WHERE NOT (n = ANY (SELECT max(n) FROM s HAVING count(*) > 0))",
            &cat,
        )
        .expect("NOT col HAVING ANY");
        assert!(
            matches!(
                not_having_any_col,
                SqlPlan::Join {
                    join_type: JoinType::AntiNullAware,
                    condition: None,
                    ..
                }
            ),
            "{not_having_any_col:?}"
        );

        let not_having_any_expr = plan(
            "SELECT id FROM t WHERE NOT (n + 0 = ANY (SELECT max(n) FROM s HAVING count(*) > 0))",
            &cat,
        )
        .expect("NOT expr HAVING ANY");
        assert!(
            matches!(
                not_having_any_expr,
                SqlPlan::Join {
                    join_type: JoinType::Anti,
                    condition: Some(SqlExpr::Case { .. }),
                    ..
                }
            ),
            "{not_having_any_expr:?}"
        );
    }

    #[test]
    fn correlated_quantified_and_multi_engine_dml_plan_cleanly() {
        for engine in [
            EngineType::DocumentStrict,
            EngineType::DocumentSchemaless,
            EngineType::Columnar,
            EngineType::KeyValue,
        ] {
            let cat = test_catalog(engine);

            let corr_eq_any = plan(
                "SELECT id FROM t WHERE id = SOME (SELECT s.id FROM s WHERE s.k = t.k)",
                &cat,
            )
            .expect("correlated = SOME");
            assert!(
                matches!(
                    corr_eq_any,
                    SqlPlan::Join {
                        join_type: JoinType::Semi,
                        ref on,
                        condition: None,
                        ..
                    } if on.len() == 2
                ),
                "{engine:?}: {corr_eq_any:?}"
            );

            let corr_ne_all = plan(
                "SELECT id FROM t WHERE id <> ALL (SELECT s.id FROM s WHERE s.k = t.k)",
                &cat,
            )
            .expect("correlated <> ALL");
            assert!(
                matches!(
                    corr_ne_all,
                    SqlPlan::Join {
                        join_type: JoinType::AntiNullAwareCorrelated,
                        ref on,
                        condition: None,
                        ..
                    } if on.len() == 2
                ),
                "{engine:?}: {corr_ne_all:?}"
            );

            let corr_gt_all = plan(
                "SELECT id FROM t WHERE n + 1 > ALL (SELECT s.n FROM s WHERE s.k = t.k)",
                &cat,
            )
            .expect("correlated > ALL");
            let SqlPlan::Join {
                join_type,
                on,
                condition: Some(SqlExpr::Case { .. }),
                right,
                ..
            } = corr_gt_all
            else {
                panic!("{engine:?}: expected correlated Anti join, got {corr_gt_all:?}");
            };
            assert_eq!(join_type, JoinType::Anti);
            assert_eq!(on.len(), 1);
            if matches!(engine, EngineType::Columnar | EngineType::KeyValue) {
                assert!(
                    format!("{right:?}").contains("Subquery"),
                    "{engine:?} inner side should isolate working columns: {right:?}"
                );
            }

            let corr_agg = plan(
                "SELECT id FROM t WHERE n > ALL (SELECT count(*) FROM s WHERE s.k = t.k)",
                &cat,
            )
            .expect("correlated agg ALL");
            assert!(
                matches!(
                    corr_agg,
                    SqlPlan::Join {
                        join_type: JoinType::ScalarLeft,
                        ..
                    }
                ),
                "{engine:?}: {corr_agg:?}"
            );

            let upd = plan(
                "UPDATE t SET n = 9 WHERE n + 0 > ANY (SELECT n FROM s)",
                &cat,
            )
            .expect("UPDATE ANY");
            assert!(matches!(
                upd,
                SqlPlan::Update {
                    selection_query: Some(_),
                    ..
                }
            ));

            let del = plan(
                "DELETE FROM t WHERE n <= ALL (SELECT s.n FROM s WHERE s.k = t.k)",
                &cat,
            )
            .expect("DELETE ALL");
            assert!(matches!(
                del,
                SqlPlan::Delete {
                    selection_query: Some(_),
                    ..
                }
            ));
        }
    }

    #[test]
    fn errors_and_recursive_cte_self_ref_rejection() {
        let cat = test_catalog(EngineType::DocumentStrict);

        let nested_lhs = plan(
            "SELECT id FROM t WHERE (SELECT id FROM t LIMIT 1) > ANY (SELECT id FROM s)",
            &cat,
        );
        assert!(
            matches!(nested_lhs, Err(SqlError::FeatureNotSupported { .. })),
            "{nested_lhs:?}"
        );

        let bad_op = plan("SELECT id FROM t WHERE id ~ ANY (SELECT id FROM s)", &cat);
        assert!(
            matches!(bad_op, Err(SqlError::Unsupported { .. })),
            "{bad_op:?}"
        );

        let bad_like_op = plan("SELECT id FROM t WHERE id ~~ ALL (SELECT id FROM s)", &cat);
        assert!(
            matches!(bad_like_op, Err(SqlError::Unsupported { .. })),
            "{bad_like_op:?}"
        );

        let multi_col = plan("SELECT id FROM t WHERE n > ALL (SELECT id, n FROM s)", &cat);
        assert!(
            matches!(multi_col, Err(SqlError::Unsupported { .. })),
            "{multi_col:?}"
        );

        let missing_lhs = plan("SELECT id FROM t WHERE nope > ANY (SELECT n FROM s)", &cat);
        assert!(
            matches!(missing_lhs, Err(SqlError::UnknownColumn { .. })),
            "{missing_lhs:?}"
        );

        let corr_limit = plan(
            "SELECT id FROM t WHERE n > ANY (SELECT s.n FROM s WHERE s.k = t.k LIMIT 1)",
            &cat,
        );
        assert!(
            matches!(corr_limit, Err(SqlError::FeatureNotSupported { ref detail }) if detail.contains("inside ANY")),
            "{corr_limit:?}"
        );

        let corr_ineq = plan(
            "SELECT id FROM t WHERE n <= ALL (SELECT s.n FROM s WHERE s.k > t.k)",
            &cat,
        );
        assert!(
            matches!(corr_ineq, Err(SqlError::FeatureNotSupported { ref detail }) if detail.contains("inside ALL")),
            "{corr_ineq:?}"
        );

        let rec_cte = plan(
            "WITH RECURSIVE r AS (SELECT n FROM t UNION ALL SELECT n + 1 FROM r WHERE n > ANY (SELECT n FROM r)) SELECT n FROM r",
            &cat,
        );
        assert!(
            matches!(rec_cte, Err(SqlError::InvalidRecursiveSelfRef { .. })),
            "{rec_cte:?}"
        );
    }
}
