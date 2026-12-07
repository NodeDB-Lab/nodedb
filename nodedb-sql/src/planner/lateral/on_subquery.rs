// SPDX-License-Identifier: Apache-2.0

//! Subqueries in the ON predicate of a JOIN LATERAL.
//!
//! An INNER or CROSS LATERAL gives the same rows for an ON filter as for
//! the same filter in WHERE. Each ON subquery becomes a semi, anti or
//! scalar cross join over the lateral rows, at the LATERAL's place in the
//! join chain.
//!
//! A LEFT LATERAL tests its ON predicate per merged row, before it decides
//! to null-extend an outer row. The join itself tests each ON subquery. Each
//! subquery runs once, and the join matches every merged row against its
//! rows. A correlated subquery runs decorrelated: its rows carry each
//! correlation column under a working key, and the test probes them by the
//! merged row's correlation values.

use sqlparser::ast;

use super::predicate_walk::{conjuncts, holds_subquery};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::select::{convert_where_to_filters_with_catalog, wrap_subquery_joins_filtered};
use crate::planner::subquery::scalar::{scalar_side_body, scalar_value_key, working_side_body};
use crate::planner::subquery::scalar_correlated::scalar_present_key;
use crate::planner::subquery::{SubqueryExtraction, SubqueryJoin, extract_subqueries};
use crate::resolver::columns::TableScope;
use crate::types::*;

/// The ON predicate of a JOIN LATERAL, split by AND conjunct.
pub(crate) struct OnPredicate {
    /// The conjuncts that hold no subquery, AND-ed. The join tests them as
    /// its ON filters.
    pub plain: Option<ast::Expr>,
    /// The conjuncts that hold a subquery, AND-ed.
    pub subqueries: Option<ast::Expr>,
}

impl OnPredicate {
    /// `on` split into its plain conjuncts and its subquery conjuncts.
    pub(crate) fn split(on: &ast::Expr) -> Self {
        let mut parts = Vec::new();
        conjuncts(on, &mut parts);
        let (with, without): (Vec<&ast::Expr>, Vec<&ast::Expr>) =
            parts.into_iter().partition(|part| holds_subquery(part));
        Self {
            plain: and_of(without),
            subqueries: and_of(with),
        }
    }
}

/// `parts` AND-ed in order. `None` for no part.
fn and_of(parts: Vec<&ast::Expr>) -> Option<ast::Expr> {
    parts
        .into_iter()
        .cloned()
        .reduce(|left, right| ast::Expr::BinaryOp {
            left: Box::new(left),
            op: ast::BinaryOperator::And,
            right: Box::new(right),
        })
}

/// What planning an ON subquery reads.
pub(crate) struct OnSubqueryScope<'a> {
    /// The FROM scope, naming fields by their merged-row qualifier.
    pub rows_scope: &'a TableScope,
    pub catalog: &'a dyn SqlCatalog,
    pub functions: &'a FunctionRegistry,
    pub temporal: crate::TemporalScope,
}

impl OnSubqueryScope<'_> {
    /// The subqueries of `predicate` as joins, and the comparisons left once
    /// each scalar subquery reads as its value.
    fn extract(&self, predicate: &ast::Expr) -> Result<(Vec<SubqueryJoin>, Vec<Filter>)> {
        let SubqueryExtraction {
            joins,
            remaining_where,
            where_scope,
            ..
        } = extract_subqueries(
            predicate,
            self.rows_scope,
            self.catalog,
            self.functions,
            self.temporal,
        )?;
        let filters = match &remaining_where {
            Some(expr) => convert_where_to_filters_with_catalog(expr, &where_scope, self.catalog)?,
            None => Vec::new(),
        };
        Ok((joins, filters))
    }

    /// The rows of an INNER or CROSS LATERAL, `rows`, joined with each
    /// subquery of `predicate`. The joins hold the scalar comparisons.
    pub(crate) fn join_rows(&self, rows: SqlPlan, predicate: &ast::Expr) -> Result<SqlPlan> {
        let (joins, filters) = self.extract(predicate)?;
        Ok(wrap_subquery_joins_filtered(rows, joins, filters))
    }

    /// The subqueries of `predicate` as tests a LEFT LATERAL runs per
    /// merged row.
    pub(crate) fn tests(&self, predicate: &ast::Expr) -> Result<Vec<LateralOnSubquery>> {
        let (joins, mut filters) = self.extract(predicate)?;
        let mut tests = joins.into_iter().map(on_test).collect::<Result<Vec<_>>>()?;
        // Every scalar value is in the merged row before any comparison
        // runs, so the last scalar test holds them all.
        let last_scalar = tests.iter_mut().rev().find(|test| {
            matches!(
                test.kind,
                LateralOnKind::Scalar { .. } | LateralOnKind::ScalarKeyed { .. }
            )
        });
        match last_scalar {
            Some(test) => test.filters = std::mem::take(&mut filters),
            None if filters.is_empty() => {}
            None => {
                return Err(SqlError::FeatureNotSupported {
                    detail: "a subquery in the ON clause of LEFT JOIN LATERAL must be an \
                             IN, NOT IN, EXISTS or NOT EXISTS predicate, or a comparison \
                             with a scalar subquery as one operand"
                        .into(),
                });
            }
        }
        Ok(tests)
    }
}

/// The per-merged-row test of one subquery join.
fn on_test(join: SubqueryJoin) -> Result<LateralOnSubquery> {
    let SubqueryJoin {
        on,
        outer_fields,
        inner_plan,
        join_type,
        condition,
    } = join;
    if condition.is_some() {
        return Err(SqlError::FeatureNotSupported {
            detail: "an expression on the left of IN in the ON clause of LEFT JOIN LATERAL \
                     is not supported"
                .into(),
        });
    }
    let keys: Vec<(String, String)> = outer_fields
        .into_iter()
        .zip(on.into_iter().map(|(_, inner)| inner))
        .collect();
    let kind = match join_type {
        JoinType::Semi => LateralOnKind::Semi,
        JoinType::Anti => LateralOnKind::Anti,
        JoinType::AntiNullAware => LateralOnKind::AntiNullAware,
        JoinType::AntiNullAwareCorrelated => LateralOnKind::AntiNullAwareCorrelated,
        JoinType::ScalarCross | JoinType::ScalarLeft => {
            let (qualifier, body) =
                scalar_side_body(inner_plan).ok_or_else(|| SqlError::FeatureNotSupported {
                    detail: "a scalar subquery in the ON clause of LEFT JOIN LATERAL planned \
                             to no single-definition body"
                        .into(),
                })?;
            let value_field = scalar_value_key();
            let row_field = format!("{qualifier}.{value_field}");
            let kind = if join_type == JoinType::ScalarLeft {
                let present_field = scalar_present_key();
                LateralOnKind::ScalarKeyed {
                    present_row_field: format!("{qualifier}.{present_field}"),
                    present_field,
                    row_field,
                    value_field,
                }
            } else {
                LateralOnKind::Scalar {
                    row_field,
                    value_field,
                }
            };
            return Ok(LateralOnSubquery {
                plan: body,
                keys,
                kind,
                filters: Vec::new(),
            });
        }
        JoinType::Inner | JoinType::Left | JoinType::Right | JoinType::Full | JoinType::Cross => {
            return Err(SqlError::FeatureNotSupported {
                detail: format!(
                    "a subquery in the ON clause of LEFT JOIN LATERAL planned as a {} join, \
                     which no merged-row test runs",
                    join_type.as_str()
                ),
            });
        }
    };
    // A correlated IN or NOT IN side keys its rows by working keys, and the
    // test reads them from the body's own rows.
    Ok(LateralOnSubquery {
        plan: working_side_body(inner_plan),
        keys,
        kind,
        filters: Vec::new(),
    })
}
