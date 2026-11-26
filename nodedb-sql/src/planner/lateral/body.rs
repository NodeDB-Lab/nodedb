// SPDX-License-Identifier: Apache-2.0

//! The plan a LATERAL join takes before the SELECT body's clauses apply.

use sqlparser::ast;

use crate::error::{Result, SqlError};
use crate::planner::select::convert_where_to_filters;
use crate::resolver::columns::TableScope;
use crate::types::*;

/// A hash join a LATERAL join rewrites to, before its SELECT list and
/// merged-row filters are set.
pub(crate) struct LateralHashJoin {
    pub left: Box<SqlPlan>,
    pub right: Box<SqlPlan>,
    pub on: Vec<(String, String)>,
    pub join_type: JoinType,
    /// The ON predicate, evaluated per joined pair. `None` for `ON true`.
    pub condition: Option<SqlExpr>,
    /// The SELECT list of the statement.
    pub projection: Vec<Projection>,
}

/// The plan a LATERAL join takes, before the outer clauses apply.
pub(crate) enum LateralBody {
    Join(LateralHashJoin),
    TopK(LateralTopKPlan),
    Loop(LateralLoopPlan),
}

impl LateralBody {
    /// The SELECT list the plan carries.
    pub(super) fn projection(&self) -> &[Projection] {
        match self {
            Self::Join(join) => &join.projection,
            Self::TopK(plan) => &plan.projection,
            Self::Loop(plan) => &plan.projection,
        }
    }

    /// The inner SELECT list, the columns the lateral relation exposes.
    pub(super) fn inner_list(&self) -> &[Projection] {
        let inner = match self {
            Self::TopK(plan) => return &plan.inner_projection,
            Self::Join(join) => join.right.as_ref(),
            Self::Loop(plan) => plan.inner.as_ref(),
        };
        if let SqlPlan::Scan { projection, .. } = inner {
            projection
        } else {
            &[]
        }
    }

    /// The body joined on the ON predicate `on`, which holds no subquery. A
    /// top-k or loop plan tests it per merged row. A hash join tests it per
    /// joined pair. Both keep an unmatched outer row under LEFT semantics.
    pub(crate) fn with_on(self, on: &ast::Expr, rows_scope: &TableScope) -> Result<Self> {
        let filters = convert_where_to_filters(on, rows_scope)?;
        Ok(match self {
            Self::Join(mut join) => {
                join.condition = filters_as_expr(filters)?;
                Self::Join(join)
            }
            Self::TopK(mut plan) => {
                plan.join_filters = filters;
                Self::TopK(plan)
            }
            Self::Loop(mut plan) => {
                plan.join_filters = filters;
                Self::Loop(plan)
            }
        })
    }

    /// The body testing each merged row against `subqueries`, the ON
    /// subqueries of a LEFT join. A hash join tests no subquery, so the
    /// planner never gives one any.
    pub(crate) fn with_on_subqueries(self, subqueries: Vec<LateralOnSubquery>) -> Result<Self> {
        match self {
            Self::TopK(mut plan) => {
                plan.on_subqueries = subqueries;
                Ok(Self::TopK(plan))
            }
            Self::Loop(mut plan) => {
                plan.on_subqueries = subqueries;
                Ok(Self::Loop(plan))
            }
            Self::Join(_) => Err(SqlError::FeatureNotSupported {
                detail: "a subquery in the ON clause of a LEFT JOIN LATERAL planned as a hash \
                         join, which tests no subquery per merged row"
                    .into(),
            }),
        }
    }

    /// The plan emitting every merged field, for a later join or a WHERE
    /// subquery to read.
    pub(crate) fn into_rows(self) -> SqlPlan {
        self.into_plan(Vec::new(), Vec::new())
    }

    /// The plan with `projection` as its SELECT list and `filters` applied to
    /// its merged rows. A join holds the filters itself. A LATERAL plan takes
    /// a tail that applies them.
    pub(super) fn into_plan(self, projection: Vec<Projection>, filters: Vec<Filter>) -> SqlPlan {
        let plan = match self {
            Self::Join(join) => {
                return SqlPlan::Join {
                    left: join.left,
                    right: join.right,
                    on: join.on,
                    join_type: join.join_type,
                    condition: join.condition,
                    limit: None,
                    projection,
                    filters,
                };
            }
            Self::TopK(plan) => SqlPlan::LateralTopK(LateralTopKPlan { projection, ..plan }),
            Self::Loop(plan) => SqlPlan::LateralLoop(LateralLoopPlan { projection, ..plan }),
        };
        if filters.is_empty() {
            return plan;
        }
        SqlPlan::Subquery {
            input: Box::new(plan),
            filters,
            projection: Vec::new(),
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            offset: 0,
            distinct: false,
            limit: None,
        }
    }
}

/// Whether `entry` evaluates an expression. A renamed column reads a field.
pub(super) fn is_evaluated(entry: &Projection) -> bool {
    match entry {
        Projection::Computed { expr, .. } => !matches!(expr, SqlExpr::Column { .. }),
        Projection::CpComputed { .. } => true,
        Projection::Column(_) | Projection::Star | Projection::QualifiedStar(_) => false,
    }
}

/// The ON predicate's filters as one expression, for a hash join to test per
/// joined pair. `None` for no filter. A WHERE-style conversion yields only
/// expression filters, so any other filter is refused.
fn filters_as_expr(filters: Vec<Filter>) -> Result<Option<SqlExpr>> {
    let mut exprs = Vec::with_capacity(filters.len());
    for filter in filters {
        match filter.expr {
            FilterExpr::Expr(expr) => exprs.push(expr),
            FilterExpr::Comparison { .. }
            | FilterExpr::InList { .. }
            | FilterExpr::Between { .. }
            | FilterExpr::IsNull { .. }
            | FilterExpr::IsNotNull { .. }
            | FilterExpr::And(_)
            | FilterExpr::Or(_)
            | FilterExpr::Not(_) => {
                return Err(SqlError::Unsupported {
                    detail: "the ON predicate of JOIN LATERAL has no expression form; \
                             write it as a plain comparison"
                        .into(),
                });
            }
        }
    }
    Ok(exprs.into_iter().reduce(|left, right| SqlExpr::BinaryOp {
        left: Box::new(left),
        op: BinaryOp::And,
        right: Box::new(right),
    }))
}
