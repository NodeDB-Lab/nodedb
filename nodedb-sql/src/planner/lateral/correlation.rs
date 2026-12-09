// SPDX-License-Identifier: Apache-2.0

//! Extract correlation predicates from a LATERAL subquery's WHERE clause.
//!
//! A correlated predicate is one where one side references an outer
//! relation and the other side references the inner table. Each outer
//! relation is identified by its alias or name.

use sqlparser::ast::{self, Expr, SetExpr};

use crate::parser::normalize::normalize_ident;
use crate::resolver::columns::TableScope;

/// A column of an outer relation that a correlation reads.
#[derive(Debug, Clone)]
pub struct OuterColumn {
    /// The alias or name of the outer relation, as the subquery writes it.
    pub table: String,
    pub column: String,
}

impl OuterColumn {
    /// The key an outer row holds this column under. A merged outer row
    /// keys each field `qualifier.column`. A single relation's row keys it
    /// bare.
    pub fn row_key(&self, merged: bool) -> String {
        if merged {
            format!("{}.{}", self.table, self.column)
        } else {
            self.column.clone()
        }
    }
}

/// A single equi-correlation pair extracted from the subquery WHERE.
///
/// `outer` is the column on the outer (driving) side. `inner_col` is the
/// column name on the inner (lateral) side.
#[derive(Debug, Clone)]
pub struct CorrelationEq {
    pub outer: OuterColumn,
    pub inner_col: String,
}

/// A non-equi correlated predicate `inner_col <op> outer`.
#[derive(Debug, Clone)]
pub struct NonEquiCorrelation {
    pub inner_col: String,
    pub outer: OuterColumn,
}

/// Result of analysing a lateral subquery's WHERE clause.
#[derive(Debug, Default)]
pub struct CorrelationAnalysis {
    /// Equi-join pairs extracted from `inner.col = outer.col`.
    pub equi_keys: Vec<CorrelationEq>,
    /// Non-equi correlated predicates. Their presence forces the
    /// `LateralLoop` shape. The predicates also stay verbatim in `remaining`.
    pub non_equi: Vec<NonEquiCorrelation>,
    /// WHERE expression with the equi correlated predicates stripped. Those
    /// become join keys or correlation keys. Non-equi correlated predicates
    /// stay here. They lower to `*Column` scan filters whose outer operand
    /// the Data Plane binds per outer row. `None` when nothing remains.
    pub remaining: Option<Expr>,
}

/// Analyse the WHERE clause of a LATERAL subquery.
///
/// `outer_relations` are the aliases or names of every relation before the
/// LATERAL (e.g. `["u", "g"]` for `FROM users u JOIN tags g ON ...`). A
/// compound identifier qualified by any of them is a correlation reference.
/// Only predicates pairing one outer column with one inner column become
/// `equi_keys` or `non_equi`; outer-to-outer predicates remain in `remaining`.
pub fn analyse_lateral_where(
    subquery: &ast::Query,
    outer_relations: &[&str],
) -> CorrelationAnalysis {
    analyse_lateral_where_impl(subquery, outer_relations, None)
}

/// Analyse the WHERE clause of a LATERAL subquery with its inner `TableScope`
/// so inner operands are verified against resolved inner relations/columns.
pub(super) fn analyse_lateral_where_in_scope(
    subquery: &ast::Query,
    outer_relations: &[&str],
    inner_scope: &TableScope,
) -> CorrelationAnalysis {
    analyse_lateral_where_impl(subquery, outer_relations, Some(inner_scope))
}

fn analyse_lateral_where_impl(
    subquery: &ast::Query,
    outer_relations: &[&str],
    inner_scope: Option<&TableScope>,
) -> CorrelationAnalysis {
    let select = match subquery.body.as_ref() {
        SetExpr::Select(s) => s,
        _ => return CorrelationAnalysis::default(),
    };
    let Some(where_expr) = &select.selection else {
        return CorrelationAnalysis::default();
    };
    let inner_name = super::subquery::inner_reference_name(select).ok();

    let mut analysis = CorrelationAnalysis::default();
    analysis.remaining = extract_correlation_recursive(
        where_expr,
        outer_relations,
        inner_scope,
        inner_name.as_deref(),
        &mut analysis.equi_keys,
        &mut analysis.non_equi,
    );
    analysis
}

/// Whether `qualifier` names one of `outer_relations`.
fn is_outer(qualifier: &str, outer_relations: &[&str]) -> bool {
    outer_relations
        .iter()
        .any(|relation| relation.eq_ignore_ascii_case(qualifier))
}

/// Classification of one operand in a binary WHERE predicate.
enum OperandRole {
    Outer(OuterColumn),
    Inner(String),
    Other,
}

/// Classify a predicate operand as an outer column, an inner column, or neither.
fn classify_operand(
    expr: &Expr,
    outer_relations: &[&str],
    inner_scope: Option<&TableScope>,
    inner_name: Option<&str>,
) -> OperandRole {
    let mut current = expr;
    while let Expr::Nested(inner) = current {
        current = inner;
    }
    match current {
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            let table = normalize_ident(&parts[0]);
            let column = normalize_ident(&parts[1]);
            if is_outer(&table, outer_relations) {
                OperandRole::Outer(OuterColumn { table, column })
            } else if inner_scope.is_some_and(|scope| scope.table_by_ref(&table).is_some())
                || (inner_scope.is_none()
                    && inner_name.is_none_or(|name| name.eq_ignore_ascii_case(&table)))
            {
                OperandRole::Inner(column)
            } else {
                OperandRole::Other
            }
        }
        Expr::Identifier(ident) => {
            let column = normalize_ident(ident);
            if inner_scope.is_none_or(|scope| scope.check_name(None, &column).is_ok()) {
                OperandRole::Inner(column)
            } else {
                OperandRole::Other
            }
        }
        _ => OperandRole::Other,
    }
}

/// Walk the WHERE expression, extracting correlated predicates.
///
/// Returns `None` when the expression was fully consumed. Returns
/// `Some(expr)` when a residual remains.
fn extract_correlation_recursive(
    expr: &Expr,
    outer_relations: &[&str],
    inner_scope: Option<&TableScope>,
    inner_name: Option<&str>,
    equi_keys: &mut Vec<CorrelationEq>,
    non_equi: &mut Vec<NonEquiCorrelation>,
) -> Option<Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            let l = extract_correlation_recursive(
                left,
                outer_relations,
                inner_scope,
                inner_name,
                equi_keys,
                non_equi,
            );
            let r = extract_correlation_recursive(
                right,
                outer_relations,
                inner_scope,
                inner_name,
                equi_keys,
                non_equi,
            );
            match (l, r) {
                (None, None) => None,
                (Some(e), None) | (None, Some(e)) => Some(e),
                (Some(l), Some(r)) => Some(Expr::BinaryOp {
                    left: Box::new(l),
                    op: ast::BinaryOperator::And,
                    right: Box::new(r),
                }),
            }
        }

        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::Eq,
            right,
        } => match (
            classify_operand(left, outer_relations, inner_scope, inner_name),
            classify_operand(right, outer_relations, inner_scope, inner_name),
        ) {
            (OperandRole::Outer(outer), OperandRole::Inner(inner_col))
            | (OperandRole::Inner(inner_col), OperandRole::Outer(outer)) => {
                equi_keys.push(CorrelationEq { outer, inner_col });
                None
            }
            // Outer-to-outer equalities (and non-column expressions) are not
            // inner correlations; leave them in `remaining`.
            _ => Some(expr.clone()),
        },

        // A non-equi predicate between an inner column and an outer column
        // stays in the residual WHERE, so the executor binds its outer operand
        // per outer row. Outer-to-outer comparisons stay only in `remaining`.
        Expr::BinaryOp { .. } => {
            extract_non_equi_correlation(expr, outer_relations, inner_scope, inner_name, non_equi);
            Some(expr.clone())
        }

        Expr::Nested(inner) => extract_correlation_recursive(
            inner,
            outer_relations,
            inner_scope,
            inner_name,
            equi_keys,
            non_equi,
        ),

        _ => Some(expr.clone()),
    }
}

/// Record the non-equi correlation of a binary predicate in `non_equi` only
/// when one operand is strictly outer and the other is strictly inner.
fn extract_non_equi_correlation(
    expr: &Expr,
    outer_relations: &[&str],
    inner_scope: Option<&TableScope>,
    inner_name: Option<&str>,
    non_equi: &mut Vec<NonEquiCorrelation>,
) {
    let Expr::BinaryOp { left, right, .. } = expr else {
        return;
    };
    match (
        classify_operand(left, outer_relations, inner_scope, inner_name),
        classify_operand(right, outer_relations, inner_scope, inner_name),
    ) {
        (OperandRole::Inner(inner_col), OperandRole::Outer(outer))
        | (OperandRole::Outer(outer), OperandRole::Inner(inner_col)) => {
            non_equi.push(NonEquiCorrelation { inner_col, outer });
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parser::statement::parse_sql;
    use crate::resolver::columns::test_support::open_scope;

    fn lateral_query(sql: &str) -> ast::Query {
        let statements = parse_sql(sql).expect("parses");
        let ast::Statement::Query(query) = statements.into_iter().next().expect("query") else {
            panic!("not a query");
        };
        *query
    }

    #[test]
    fn outer_to_outer_predicates_stay_in_remaining_without_bogus_correlation() {
        let inner_scope = open_scope("o");
        for sql in [
            "SELECT o.amount FROM orders o WHERE u.id = g.id",
            "SELECT o.amount FROM orders o WHERE u.id = u.parent_id",
            "SELECT o.amount FROM orders o WHERE u.id > g.id",
            "SELECT o.amount FROM orders o WHERE bogus.col = u.id",
        ] {
            let q = lateral_query(sql);
            let analysis = analyse_lateral_where_in_scope(&q, &["u", "g"], &inner_scope);
            assert!(
                analysis.equi_keys.is_empty(),
                "{sql}: expected no equi_keys, got {:?}",
                analysis.equi_keys
            );
            assert!(
                analysis.non_equi.is_empty(),
                "{sql}: expected no non_equi, got {:?}",
                analysis.non_equi
            );
            assert!(
                analysis.remaining.is_some(),
                "{sql}: predicate must stay in remaining"
            );
        }
    }

    #[test]
    fn mixed_inner_outer_and_outer_to_outer_extracts_only_valid_correlation() {
        let inner_scope = open_scope("o");
        let q =
            lateral_query("SELECT o.amount FROM orders o WHERE o.cust_id = u.id AND u.id = g.id");
        let analysis = analyse_lateral_where_in_scope(&q, &["u", "g"], &inner_scope);
        assert_eq!(analysis.equi_keys.len(), 1);
        assert_eq!(analysis.equi_keys[0].outer.table, "u");
        assert_eq!(analysis.equi_keys[0].outer.column, "id");
        assert_eq!(analysis.equi_keys[0].inner_col, "cust_id");
        assert!(analysis.non_equi.is_empty());
        assert_eq!(
            analysis.remaining.as_ref().map(|e| e.to_string()),
            Some("u.id = g.id".to_string())
        );
    }

    #[test]
    fn parenthesized_and_bare_inner_operands_correlate_when_valid() {
        let inner_scope = open_scope("o");
        let q = lateral_query(
            "SELECT o.amount FROM orders o WHERE (cust_id) = (u.id) AND o.amount > u.floor",
        );
        let analysis = analyse_lateral_where_in_scope(&q, &["u"], &inner_scope);
        assert_eq!(analysis.equi_keys.len(), 1);
        assert_eq!(analysis.equi_keys[0].outer.table, "u");
        assert_eq!(analysis.equi_keys[0].inner_col, "cust_id");
        assert_eq!(analysis.non_equi.len(), 1);
        assert_eq!(analysis.non_equi[0].inner_col, "amount");
        assert_eq!(analysis.non_equi[0].outer.table, "u");
    }
}
