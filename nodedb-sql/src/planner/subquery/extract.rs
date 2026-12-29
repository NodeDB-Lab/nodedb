// SPDX-License-Identifier: Apache-2.0

//! The WHERE-clause walk that pulls subquery predicates out into joins.
//!
//! Rewrites WHERE-clause subqueries into semi/anti joins so the existing
//! hash-join executor handles them without a dedicated subquery engine.
//!
//! Supported patterns:
//!   - `WHERE col IN (SELECT col2 FROM tbl ...)` → semi-join
//!   - `WHERE col NOT IN (SELECT col2 FROM tbl ...)` → anti-join
//!   - `WHERE EXISTS (SELECT ... )` → semi-join
//!   - `WHERE NOT EXISTS (SELECT ... )` → anti-join
//!   - `WHERE col > (SELECT AGG(...) FROM tbl ...)` → scalar subquery (materialized)
//!   - `WHERE (SELECT ...) > col` → the same, with the subquery on the left
//!
//! A subquery that reads the outer query joins on its correlation keys: a
//! scalar as a scalar left join, `IN` as a semi join and `NOT IN` as a
//! correlated null-aware anti join.

use sqlparser::ast::{self, Expr};

use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::resolver::columns::{ColumnNaming, ResolvedTable, TableScope};
use crate::types::*;

/// Result of extracting subqueries from a WHERE clause.
pub struct SubqueryExtraction {
    /// Semi, anti and scalar cross joins to wrap around the base read.
    pub joins: Vec<SubqueryJoin>,
    /// Remaining WHERE expression with subqueries removed (None if nothing remains).
    pub remaining_where: Option<Expr>,
    /// The scope `remaining_where` resolves against: the outer scope, with
    /// each scalar subquery's working qualifier added.
    pub where_scope: TableScope,
    /// How many scalar subqueries the WHERE clause holds. Each takes a
    /// position, so a SELECT-list scalar numbers after them.
    pub scalar_count: usize,
}

/// What the WHERE walk pulls out.
struct Extracted {
    joins: Vec<SubqueryJoin>,
    /// The working qualifier of each scalar subquery, in WHERE order.
    scalar_values: Vec<String>,
    /// Monotonic counter of IN subqueries, keeping working qualifiers distinct.
    in_count: usize,
}

/// A subquery that was rewritten as a join.
pub struct SubqueryJoin {
    /// Equi-join keys as `(outer column, inner column)` pairs. Empty for an
    /// uncorrelated subquery: the probe then treats every inner row as a
    /// candidate, which is what `EXISTS` over an unrelated table means.
    pub on: Vec<(String, String)>,
    /// The outer column of each `on` pair, named as the outer scope's rows
    /// key it. Over a join's merged rows that is `qualifier.column`.
    pub outer_fields: Vec<String>,
    /// The planned inner SELECT.
    pub inner_plan: SqlPlan,
    /// Semi (IN / EXISTS), Anti (NOT EXISTS), a null-aware anti join
    /// (NOT IN), or a scalar join.
    pub join_type: JoinType,
    /// Residual ON predicate evaluated against merged candidate rows, used when
    /// the left side of `IN (SELECT ...)` is a general scalar expression.
    pub condition: Option<SqlExpr>,
}

impl SubqueryJoin {
    /// This join, probing with each outer key as the rows of `outer` key it.
    ///
    /// Over a join's merged rows two relations can share a column name, so
    /// the probe names the field of the relation the query names. Over a
    /// single relation's rows the field is the bare column, while
    /// `outer_fields` can carry the qualifier as written.
    pub(super) fn keyed_on_rows_of(mut self, outer: &TableScope) -> Self {
        match outer.column_naming() {
            ColumnNaming::JoinRow | ColumnNaming::JoinWriteRow => {
                for ((key, _), field) in self.on.iter_mut().zip(&self.outer_fields) {
                    key.clone_from(field);
                }
            }
            ColumnNaming::AsWritten | ColumnNaming::OutputRow => {}
        }
        self
    }
}

/// Extract subquery predicates from a WHERE clause.
///
/// `outer` is the scope of the enclosing query, so a correlated reference
/// inside a subquery resolves against the relation that owns it.
///
/// Returns the extracted subquery joins and the remaining WHERE expression
/// (with subquery predicates removed). If the entire WHERE is a single
/// subquery predicate, `remaining_where` is `None`.
pub fn extract_subqueries(
    expr: &Expr,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<SubqueryExtraction> {
    let mut extracted = Extracted {
        joins: Vec::new(),
        scalar_values: Vec::new(),
        in_count: 0,
    };
    let mut remaining =
        extract_recursive(expr, &mut extracted, outer, catalog, functions, temporal)?;
    if let Some(rem) = &mut remaining {
        let (joins, qualifiers) = super::quantified_scalar::rewrite_quantified_exprs(
            rem,
            extracted.scalar_values.len(),
            super::quantified_scalar::ScalarSubqueries::Join,
            outer,
            catalog,
            functions,
            temporal,
        )?;
        extracted.joins.extend(joins);
        extracted.scalar_values.extend(qualifiers);
    }
    let scalar_count = extracted.scalar_values.len();
    let where_scope = scalar_value_scope(outer, extracted.scalar_values)?;
    Ok(SubqueryExtraction {
        joins: extracted
            .joins
            .into_iter()
            .map(|join| join.keyed_on_rows_of(outer))
            .collect(),
        remaining_where: remaining,
        where_scope,
        scalar_count,
    })
}

/// `outer` with each scalar subquery's working qualifier added as a
/// relation only a qualified reference reaches. The comparison reads the
/// value as `<qualifier>.<column>`, and any column name resolves there.
pub(crate) fn scalar_value_scope(
    outer: &TableScope,
    qualifiers: Vec<String>,
) -> Result<TableScope> {
    let mut scope = outer.clone();
    for qualifier in qualifiers {
        scope.add_qualified_only(ResolvedTable {
            info: crate::resolver::derived::open_subquery_relation(&qualifier),
            name: qualifier,
            alias: None,
        })?;
    }
    Ok(scope)
}

/// Recursively walk the WHERE expression, extracting subquery predicates.
///
/// Returns `None` if the entire expression was consumed (subquery-only),
/// or `Some(expr)` with the remaining non-subquery predicates.
fn extract_recursive(
    expr: &Expr,
    out: &mut Extracted,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Option<Expr>> {
    match expr {
        // AND: recurse both sides, reconstruct with remaining parts.
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            let left_remaining = extract_recursive(left, out, outer, catalog, functions, temporal)?;
            let right_remaining =
                extract_recursive(right, out, outer, catalog, functions, temporal)?;
            match (left_remaining, right_remaining) {
                (None, None) => Ok(None),
                (Some(l), None) => Ok(Some(l)),
                (None, Some(r)) => Ok(Some(r)),
                (Some(l), Some(r)) => Ok(Some(Expr::BinaryOp {
                    left: Box::new(l),
                    op: ast::BinaryOperator::And,
                    right: Box::new(r),
                })),
            }
        }

        // IN (SELECT ...): rewrite as semi-join.
        Expr::InSubquery {
            expr: outer_expr,
            subquery,
            negated,
        } => {
            if let Some(comparison) =
                super::in_list::scalar_comparison(outer_expr, subquery, *negated, functions)
            {
                return extract_recursive(&comparison, out, outer, catalog, functions, temporal);
            }
            let in_index = out.in_count;
            out.in_count += 1;
            if let Some(join) = super::in_list::try_plan_in_subquery(
                outer_expr, subquery, *negated, in_index, outer, catalog, functions, temporal,
            )? {
                out.joins.push(join);
                Ok(None) // This predicate is consumed.
            } else {
                // Cannot plan as join — return original expression.
                Ok(Some(expr.clone()))
            }
        }

        // Scalar subquery comparison: `col > (SELECT AGG(...) FROM ...)`, with
        // the subquery on either side. Each subquery operand reads as its
        // value in the comparison.
        Expr::BinaryOp { left, op, right } if is_comparison_op(op) => {
            let left = scalar_operand(left, out, outer, catalog, functions, temporal)?;
            let right = scalar_operand(right, out, outer, catalog, functions, temporal)?;
            Ok(Some(Expr::BinaryOp {
                left: Box::new(left),
                op: op.clone(),
                right: Box::new(right),
            }))
        }

        // EXISTS (SELECT ...): rewrite as semi-join.
        // NOT EXISTS (SELECT ...): rewrite as anti-join.
        //
        // A shape the planner cannot lower raises a typed error naming that
        // shape. Leaving the node in the residual WHERE would instead surface
        // it as an unsupported *expression*, which says nothing actionable.
        Expr::Exists { subquery, negated } => {
            out.joins.push(super::exists::plan_exists_subquery(
                subquery, *negated, outer, catalog, functions, temporal,
            )?);
            Ok(None)
        }

        // `<expr> <op> ANY|SOME|ALL (SELECT ...)` and `NOT (...)` wrapping
        // one: rewrite as semi, anti, or scalar comparison join.
        Expr::AnyOp { .. }
        | Expr::AllOp { .. }
        | Expr::UnaryOp {
            op: ast::UnaryOperator::Not,
            ..
        } => {
            let Some(quantified) = super::quantified::extract_quantified_subquery(expr)? else {
                return Ok(Some(expr.clone()));
            };
            match super::quantified::plan_quantified_subquery(
                super::quantified::QuantifiedQuery {
                    quantified,
                    outer,
                    catalog,
                    functions,
                    temporal,
                },
                &mut out.in_count,
            )? {
                super::quantified::QuantifiedPlan::Joined(join) => {
                    out.joins.push(*join);
                    Ok(None)
                }
                super::quantified::QuantifiedPlan::Rewritten(comparison) => {
                    extract_recursive(&comparison, out, outer, catalog, functions, temporal)
                }
            }
        }

        // Nested parentheses.
        Expr::Nested(inner) => extract_recursive(inner, out, outer, catalog, functions, temporal),

        // Not a subquery pattern — return as-is.
        _ => Ok(Some(expr.clone())),
    }
}

/// `operand` of a comparison, with a scalar subquery replaced by the
/// reference to its value. The subquery joins through `out`. Any other
/// operand, and a subquery no scalar plan takes, is returned as written.
fn scalar_operand(
    operand: &Expr,
    out: &mut Extracted,
    outer: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: crate::TemporalScope,
) -> Result<Expr> {
    let Expr::Subquery(subquery) = operand else {
        return Ok(operand.clone());
    };
    let index = out.scalar_values.len();
    match super::scalar::try_plan_scalar_subquery(
        subquery, index, outer, catalog, functions, temporal,
    )? {
        Some(scalar) => {
            out.joins.push(scalar.join);
            out.scalar_values.push(scalar.qualifier);
            Ok(scalar.replacement_expr)
        }
        None => Ok(operand.clone()),
    }
}

fn is_comparison_op(op: &ast::BinaryOperator) -> bool {
    matches!(
        op,
        ast::BinaryOperator::Gt
            | ast::BinaryOperator::GtEq
            | ast::BinaryOperator::Lt
            | ast::BinaryOperator::LtEq
            | ast::BinaryOperator::Eq
            | ast::BinaryOperator::NotEq
    )
}

#[cfg(test)]
mod tests {
    use crate::types::*;
    use crate::valid_time::test_catalog::{Catalog, plan};

    fn strict_catalog() -> Catalog {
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
        let tbl = |name: &str| CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                col("id", SqlDataType::String, true),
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
        };
        Catalog(vec![tbl("t"), tbl("s")])
    }

    #[test]
    fn non_conjunct_where_subqueries_lower_as_scalar_joins() {
        let cat = strict_catalog();
        for sql in [
            "SELECT id FROM t WHERE id = 'a' OR n = ANY (SELECT n FROM s)",
            "SELECT id FROM t WHERE (n = ALL (SELECT n FROM s)) IS FALSE",
            "SELECT id FROM t WHERE CASE WHEN id = 'a' THEN n = ANY (SELECT n FROM s) ELSE false END",
        ] {
            let planned = plan(sql, &cat).expect(sql);
            assert!(
                matches!(
                    planned,
                    SqlPlan::Join {
                        join_type: JoinType::ScalarCross,
                        filters: ref f,
                        ..
                    } if !f.is_empty()
                ),
                "expected filtered ScalarCross Join for `{sql}`, got {planned:?}"
            );
        }

        // A scalar subquery joins wherever the predicate holds it.
        for sql in [
            "SELECT id FROM t WHERE n > (SELECT count(*) FROM s) - 1",
            "SELECT id FROM t WHERE id = 'a' OR n > (SELECT max(n) FROM s)",
            "SELECT id FROM t WHERE NOT (n > (SELECT max(n) FROM s))",
            "SELECT id FROM t WHERE (SELECT max(n) FROM s) IS NULL",
        ] {
            let planned = plan(sql, &cat).expect(sql);
            assert!(
                matches!(
                    planned,
                    SqlPlan::Join {
                        join_type: JoinType::ScalarCross,
                        filters: ref f,
                        ..
                    } if !f.is_empty()
                ),
                "expected filtered ScalarCross Join for `{sql}`, got {planned:?}"
            );
        }

        // Top-level conjuncts continue using the Semi/Anti fast paths.
        let semi = plan("SELECT id FROM t WHERE n > ANY (SELECT n FROM s)", &cat).expect("Semi");
        assert!(matches!(
            semi,
            SqlPlan::Join {
                join_type: JoinType::Semi,
                ..
            }
        ));
    }
}
