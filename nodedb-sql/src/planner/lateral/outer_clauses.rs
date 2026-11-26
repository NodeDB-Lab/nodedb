// SPDX-License-Identifier: Apache-2.0

//! The clauses of a SELECT body that read a LATERAL join's rows.
//!
//! A LATERAL join emits one merged row per outer row and inner row. A merged
//! row keys each field `qualifier.column`. The body's own clauses apply to
//! those rows:
//!
//! - A WHERE conjunct that reads only outer columns filters the outer scan,
//!   so the join reads only the outer rows that pass it.
//! - Every other WHERE conjunct filters the merged rows.
//! - The ON predicate of `JOIN LATERAL` joins each outer row with its inner
//!   rows. A LEFT join keeps an outer row the predicate leaves unmatched.
//! - DISTINCT, DISTINCT ON, GROUP BY and aggregates read the merged rows.
//! - A SELECT-list entry that evaluates an expression reads the merged rows.
//!
//! A clause the join cannot hold runs in a tail over the join's rows.

use sqlparser::ast;

use core::ops::ControlFlow;

use sqlparser::ast::{Visit, Visitor};

use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::cp_projection::cp_entries_over_merged_rows;
use crate::planner::join::distinct_on::{
    DistinctOn, SelectDistinct, plan_distinct_on, select_distinct,
};
use crate::planner::select::{convert_projection, convert_where_to_filters, has_aggregation};
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// What the outer clauses of a LATERAL SELECT read.
pub(crate) struct LateralClauses<'a> {
    pub select: &'a ast::Select,
    /// The FROM scope, which holds the outer relations and the lateral one.
    pub scope: &'a TableScope,
    pub functions: &'a FunctionRegistry,
    /// The alias of the lateral relation.
    pub lateral_alias: &'a str,
    /// The query's ORDER BY, which DISTINCT ON ranks each group's rows by.
    pub order_by: Option<&'a ast::OrderBy>,
}

impl LateralClauses<'_> {
    /// The scope that names fields of the merged rows.
    fn joined_scope(&self) -> TableScope {
        self.scope.clone().with_column_naming(ColumnNaming::JoinRow)
    }

    /// Split the WHERE predicate. The conjuncts that read only outer
    /// columns join `outer` when it is a plain scan. The rest are returned
    /// as filters over the merged rows.
    ///
    /// The caller plans a WHERE that holds a subquery as joins over the
    /// merged rows instead, so a subquery here is an error.
    pub(crate) fn split_predicates(&self, outer: &mut SqlPlan) -> Result<Vec<Filter>> {
        let mut parts = Vec::new();
        if let Some(selection) = &self.select.selection {
            conjuncts(selection, &mut parts);
        }
        let joined_scope = self.joined_scope();
        let outer_scope = self
            .scope
            .clone()
            .with_column_naming(ColumnNaming::OutputRow);
        let mut joined = Vec::new();
        for part in parts {
            let merged = convert_where_to_filters(part, &joined_scope)?;
            if merged.iter().any(filter_holds_subquery) {
                return Err(SqlError::Unsupported {
                    detail: "a WHERE subquery over a LATERAL join reached the merged-row \
                             filters; it plans as a join over the merged rows"
                        .into(),
                });
            }
            let reads_lateral = merged
                .iter()
                .any(|filter| filter_reads_relation(filter, self.lateral_alias));
            // Only a plain outer scan reads a conjunct over its own rows. Any
            // other outer plan leaves it to the merged rows.
            if !reads_lateral && let SqlPlan::Scan { filters, .. } = &mut *outer {
                filters.extend(convert_where_to_filters(part, &outer_scope)?);
            } else {
                joined.extend(merged);
            }
        }
        Ok(joined)
    }

    /// Apply DISTINCT, GROUP BY, aggregates, the merged-row filters and the
    /// evaluated SELECT-list entries to `body`, the LATERAL join.
    pub(crate) fn finish(&self, body: LateralBody, joined: Vec<Filter>) -> Result<SqlPlan> {
        let joined_scope = self.joined_scope();
        if has_aggregation(self.select, self.functions) {
            let input = body.into_plan(Vec::new(), joined);
            let clauses = crate::planner::aggregate_clauses::plan_aggregate_clauses(
                self.select,
                None,
                &[],
                &joined_scope,
                self.functions,
            )?;
            return Ok(SqlPlan::Aggregate {
                input: Box::new(input),
                group_by: clauses.group_by,
                group_by_aliases: clauses.group_by_aliases,
                output_order: clauses.output_order,
                aggregates: clauses.aggregates,
                having: clauses.having,
                limit: crate::planner::aggregate::AGGREGATE_NO_LIMIT,
                grouping_sets: clauses.grouping_sets,
                sort_keys: Vec::new(),
            });
        }
        let distinct = match select_distinct(self.select)? {
            SelectDistinct::None => false,
            SelectDistinct::All => true,
            SelectDistinct::On(on) => {
                return plan_distinct_on(DistinctOn {
                    input: body.into_plan(Vec::new(), Vec::new()),
                    filters: joined,
                    projection: cp_entries_over_merged_rows(convert_projection(
                        &self.select.projection,
                        &joined_scope,
                    )?),
                    on,
                    order_by: self.order_by,
                    scope: &joined_scope,
                });
            }
        };
        let evaluates = body.projection().iter().any(is_evaluated);
        // A join holds its own merged-row filters and evaluates its own
        // SELECT list. A LATERAL plan with neither keeps its SELECT list.
        // An inner entry that is renamed or evaluated reads a key other than
        // its name. A join projection emits it under its bare alias, where a
        // reader over the join's rows never finds it, so a tail projects it.
        let renames_inner = body
            .inner_list()
            .iter()
            .any(|p| matches!(p, Projection::Computed { .. }));
        let direct = match &body {
            LateralBody::Join(_) => !renames_inner,
            LateralBody::TopK(_) | LateralBody::Loop(_) => !evaluates && joined.is_empty(),
        };
        if !distinct && direct {
            let projection = body.projection().to_vec();
            return Ok(body.into_plan(projection, joined));
        }
        // The tail reads the merged rows, so its SELECT list names their
        // fields by qualifier.
        let projection = cp_entries_over_merged_rows(convert_projection(
            &self.select.projection,
            &joined_scope,
        )?);
        let body_projection = projection
            .iter()
            .filter(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
            .cloned()
            .collect();
        let projection = super::lateral_star::expand_lateral_star(
            projection,
            self.lateral_alias,
            body.inner_list(),
        );
        let input = body.into_plan(body_projection, Vec::new());
        Ok(SqlPlan::Subquery {
            input: Box::new(input),
            filters: joined,
            projection,
            window_functions: Vec::new(),
            sort_keys: Vec::new(),
            offset: 0,
            distinct,
            limit: None,
        })
    }
}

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
    fn projection(&self) -> &[Projection] {
        match self {
            Self::Join(join) => &join.projection,
            Self::TopK(plan) => &plan.projection,
            Self::Loop(plan) => &plan.projection,
        }
    }

    /// The inner SELECT list, the columns the lateral relation exposes.
    fn inner_list(&self) -> &[Projection] {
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

    /// The body joined on the ON predicate `on`. A top-k or loop plan tests
    /// it per merged row. A hash join tests it per joined pair. Both keep an
    /// unmatched outer row under LEFT semantics.
    pub(crate) fn with_on(self, on: &ast::Expr, rows_scope: &TableScope) -> Result<Self> {
        let filters = convert_where_to_filters(on, rows_scope)?;
        if filters.iter().any(filter_holds_subquery) {
            return Err(SqlError::Unsupported {
                detail: "a subquery in the ON clause of JOIN LATERAL is not supported; \
                         move the subquery into the WHERE clause"
                    .into(),
            });
        }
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

    /// The plan emitting every merged field, for a later join or a WHERE
    /// subquery to read.
    pub(crate) fn into_rows(self) -> SqlPlan {
        self.into_plan(Vec::new(), Vec::new())
    }

    /// The plan with `projection` as its SELECT list and `filters` applied to
    /// its merged rows. A join holds the filters itself. A LATERAL plan takes
    /// a tail that applies them.
    fn into_plan(self, projection: Vec<Projection>, filters: Vec<Filter>) -> SqlPlan {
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
fn is_evaluated(entry: &Projection) -> bool {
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

/// The ON predicate of a `JOIN LATERAL`. `None` for `ON true` and for a
/// join with no constraint.
///
/// PostgreSQL's LATERAL takes JOIN, LEFT JOIN and CROSS JOIN. A RIGHT or FULL
/// join plans as a plain derived table before this runs. SEMI and ANTI are no
/// PostgreSQL syntax, so they are refused as a syntax error.
pub(crate) fn lateral_on_predicate<'a>(
    operator: &'a ast::JoinOperator,
    scope: &TableScope,
) -> Result<Option<&'a ast::Expr>> {
    let constraint = match operator {
        ast::JoinOperator::Join(constraint)
        | ast::JoinOperator::Inner(constraint)
        | ast::JoinOperator::CrossJoin(constraint)
        | ast::JoinOperator::Left(constraint)
        | ast::JoinOperator::LeftOuter(constraint) => constraint,
        other => {
            return Err(SqlError::Parse {
                detail: format!(
                    "LATERAL takes JOIN, LEFT JOIN, RIGHT JOIN, FULL JOIN or CROSS JOIN, \
                     not {other:?}"
                ),
            });
        }
    };
    let predicate = match constraint {
        ast::JoinConstraint::None => return Ok(None),
        ast::JoinConstraint::On(predicate) => predicate,
        ast::JoinConstraint::Using(_) | ast::JoinConstraint::Natural => {
            return Err(SqlError::Unsupported {
                detail: "JOIN LATERAL takes an ON clause, not USING or NATURAL; \
                         write the correlation inside the LATERAL subquery"
                    .into(),
            });
        }
    };
    let always_true = matches!(
        convert_expr(predicate, &ColumnScope::Relations(scope))?,
        SqlExpr::Literal(SqlValue::Bool(true))
    );
    Ok((!always_true).then_some(predicate))
}

/// Whether `expr` holds a subquery at any depth.
pub(crate) fn holds_subquery(expr: &ast::Expr) -> bool {
    struct Finder;
    impl Visitor for Finder {
        type Break = ();
        fn pre_visit_expr(&mut self, expr: &ast::Expr) -> ControlFlow<()> {
            match expr {
                ast::Expr::Subquery(_)
                | ast::Expr::Exists { .. }
                | ast::Expr::InSubquery { .. } => ControlFlow::Break(()),
                _ => ControlFlow::Continue(()),
            }
        }
    }
    expr.visit(&mut Finder).is_break()
}

/// The AND-ed conjuncts of `expr`, in order.
fn conjuncts<'a>(expr: &'a ast::Expr, out: &mut Vec<&'a ast::Expr>) {
    match expr {
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            conjuncts(left, out);
            conjuncts(right, out);
        }
        ast::Expr::Nested(inner) => conjuncts(inner, out),
        other => out.push(other),
    }
}

/// Whether `filter` reads a field of `relation`. A field with no qualifier
/// names no single relation, so it counts as a read.
fn filter_reads_relation(filter: &Filter, relation: &str) -> bool {
    let reads = |field: &str| {
        field
            .rsplit_once('.')
            .is_none_or(|(qualifier, _)| qualifier == relation)
    };
    match &filter.expr {
        FilterExpr::Comparison { field, .. }
        | FilterExpr::InList { field, .. }
        | FilterExpr::Between { field, .. }
        | FilterExpr::IsNull { field }
        | FilterExpr::IsNotNull { field } => reads(field),
        FilterExpr::And(filters) | FilterExpr::Or(filters) => filters
            .iter()
            .any(|filter| filter_reads_relation(filter, relation)),
        FilterExpr::Not(filter) => filter_reads_relation(filter, relation),
        FilterExpr::Expr(expr) => crate::types::plan::referenced_columns(expr)
            .iter()
            .any(|column| reads(column)),
    }
}

/// Whether `filter` holds a subquery.
fn filter_holds_subquery(filter: &Filter) -> bool {
    match &filter.expr {
        FilterExpr::Comparison { .. }
        | FilterExpr::InList { .. }
        | FilterExpr::Between { .. }
        | FilterExpr::IsNull { .. }
        | FilterExpr::IsNotNull { .. } => false,
        FilterExpr::And(filters) | FilterExpr::Or(filters) => {
            filters.iter().any(filter_holds_subquery)
        }
        FilterExpr::Not(filter) => filter_holds_subquery(filter),
        FilterExpr::Expr(expr) => expr_holds_subquery(expr),
    }
}

/// Whether `expr` holds a subquery at any depth.
fn expr_holds_subquery(expr: &SqlExpr) -> bool {
    match expr {
        SqlExpr::Subquery(_) => true,
        SqlExpr::Column { .. } | SqlExpr::Literal(_) | SqlExpr::Wildcard => false,
        SqlExpr::BinaryOp { left, right, .. } => {
            expr_holds_subquery(left) || expr_holds_subquery(right)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => expr_holds_subquery(expr),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            args.iter().any(expr_holds_subquery)
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand.as_deref().is_some_and(expr_holds_subquery)
                || when_then
                    .iter()
                    .any(|(when, then)| expr_holds_subquery(when) || expr_holds_subquery(then))
                || else_expr.as_deref().is_some_and(expr_holds_subquery)
        }
        SqlExpr::InList { expr, list, .. } => {
            expr_holds_subquery(expr) || list.iter().any(expr_holds_subquery)
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => expr_holds_subquery(expr) || expr_holds_subquery(low) || expr_holds_subquery(high),
        SqlExpr::Like { expr, pattern, .. } => {
            expr_holds_subquery(expr) || expr_holds_subquery(pattern)
        }
    }
}
