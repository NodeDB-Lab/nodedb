// SPDX-License-Identifier: Apache-2.0

//! Extract correlation predicates from a LATERAL subquery's WHERE clause.
//!
//! A correlated predicate is one where one side references an outer
//! relation and the other side references the inner table. Each outer
//! relation is identified by its alias or name.

use sqlparser::ast::{self, Expr, SetExpr};

use crate::parser::normalize::normalize_ident;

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
pub fn analyse_lateral_where(
    subquery: &ast::Query,
    outer_relations: &[&str],
) -> CorrelationAnalysis {
    let select = match subquery.body.as_ref() {
        SetExpr::Select(s) => s,
        _ => return CorrelationAnalysis::default(),
    };
    let Some(where_expr) = &select.selection else {
        return CorrelationAnalysis::default();
    };

    let mut analysis = CorrelationAnalysis::default();
    analysis.remaining = extract_correlation_recursive(
        where_expr,
        outer_relations,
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

/// Walk the WHERE expression, extracting correlated predicates.
///
/// Returns `None` when the expression was fully consumed. Returns
/// `Some(expr)` when a residual remains.
fn extract_correlation_recursive(
    expr: &Expr,
    outer_relations: &[&str],
    equi_keys: &mut Vec<CorrelationEq>,
    non_equi: &mut Vec<NonEquiCorrelation>,
) -> Option<Expr> {
    match expr {
        Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            let l = extract_correlation_recursive(left, outer_relations, equi_keys, non_equi);
            let r = extract_correlation_recursive(right, outer_relations, equi_keys, non_equi);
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
        } => match (compound_parts(left), compound_parts(right)) {
            (Some((lt, lc)), Some((rt, rc))) => {
                if is_outer(&lt, outer_relations) {
                    equi_keys.push(CorrelationEq {
                        outer: OuterColumn {
                            table: lt,
                            column: lc,
                        },
                        inner_col: rc,
                    });
                    None
                } else if is_outer(&rt, outer_relations) {
                    equi_keys.push(CorrelationEq {
                        outer: OuterColumn {
                            table: rt,
                            column: rc,
                        },
                        inner_col: lc,
                    });
                    None
                } else {
                    Some(expr.clone())
                }
            }
            _ => {
                // A correlated non-equi shape stays in the residual WHERE,
                // where it lowers to a runtime-bound `*Column` filter.
                if is_correlated_expr(expr, outer_relations) {
                    extract_non_equi_correlation(expr, outer_relations, non_equi);
                }
                Some(expr.clone())
            }
        },

        // A non-equi predicate over an outer relation stays in the residual
        // WHERE, so the executor binds its outer operand per outer row.
        Expr::BinaryOp { .. } => {
            if is_correlated_expr(expr, outer_relations) {
                extract_non_equi_correlation(expr, outer_relations, non_equi);
            }
            Some(expr.clone())
        }

        Expr::Nested(inner) => {
            extract_correlation_recursive(inner, outer_relations, equi_keys, non_equi)
        }

        _ => Some(expr.clone()),
    }
}

/// True when the expression references an outer relation.
fn is_correlated_expr(expr: &Expr, outer_relations: &[&str]) -> bool {
    match expr {
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            is_outer(&normalize_ident(&parts[0]), outer_relations)
        }
        Expr::BinaryOp { left, right, .. } => {
            is_correlated_expr(left, outer_relations) || is_correlated_expr(right, outer_relations)
        }
        _ => false,
    }
}

/// Record the non-equi correlation of a binary predicate in `non_equi`.
fn extract_non_equi_correlation(
    expr: &Expr,
    outer_relations: &[&str],
    non_equi: &mut Vec<NonEquiCorrelation>,
) {
    let Expr::BinaryOp { left, right, .. } = expr else {
        return;
    };
    if let (Some((lt, lc)), Some((rt, rc))) = (compound_parts(left), compound_parts(right)) {
        if is_outer(&rt, outer_relations) {
            non_equi.push(NonEquiCorrelation {
                inner_col: lc,
                outer: OuterColumn {
                    table: rt,
                    column: rc,
                },
            });
        } else if is_outer(&lt, outer_relations) {
            non_equi.push(NonEquiCorrelation {
                inner_col: rc,
                outer: OuterColumn {
                    table: lt,
                    column: lc,
                },
            });
        }
    }
}

/// Extract `(table_alias, column_name)` from a compound identifier.
fn compound_parts(expr: &Expr) -> Option<(String, String)> {
    match expr {
        Expr::CompoundIdentifier(parts) if parts.len() == 2 => {
            Some((normalize_ident(&parts[0]), normalize_ident(&parts[1])))
        }
        _ => None,
    }
}
