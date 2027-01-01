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

use super::body::LateralBody;
use super::lateral_star::NarrowedLaterals;
use super::predicate_walk::{
    conjuncts, filter_holds_subquery, filter_reads_relation, holds_subquery,
};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::cp_projection::{cp_entries_over_merged_rows, star_beside_evaluated};
use crate::planner::join::distinct_on::{
    DistinctOn, SelectDistinct, plan_distinct_on, select_distinct,
};
use crate::planner::select::{convert_where_to_filters, has_aggregation};
use crate::planner::window::convert_windowed_projection;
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
    pub temporal: crate::TemporalScope,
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
        let window_functions = crate::planner::window::extract_window_functions(
            self.select,
            self.functions,
            &joined_scope,
        )?;
        if has_aggregation(self.select, self.functions) {
            if !window_functions.is_empty() {
                return Err(SqlError::FeatureNotSupported {
                    detail: "window functions with GROUP BY or aggregates on lateral joins are not supported".into(),
                });
            }
            let input = body.into_plan(Vec::new(), joined);
            let clauses = crate::planner::aggregate_clauses::plan_aggregate_clauses(
                self.select,
                self.order_by,
                &[],
                &joined_scope,
                &self.temporal,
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
        let laterals =
            NarrowedLaterals::of_body(&body, self.lateral_alias, &self.select.from, self.scope);
        let distinct = match select_distinct(self.select)? {
            SelectDistinct::None => false,
            SelectDistinct::All => true,
            SelectDistinct::On(on) => {
                if !window_functions.is_empty() {
                    return Err(SqlError::FeatureNotSupported {
                        detail:
                            "window functions with DISTINCT ON on lateral joins are not supported"
                                .into(),
                    });
                }
                return plan_distinct_on(DistinctOn {
                    input: body.into_plan(Vec::new(), Vec::new()),
                    filters: joined,
                    projection: laterals.list_columns(cp_entries_over_merged_rows(
                        convert_windowed_projection(&self.select.projection, &joined_scope)?,
                    )),
                    on,
                    order_by: self.order_by,
                    scope: &joined_scope,
                });
            }
        };
        // A join holds its own merged-row filters and evaluates its own
        // SELECT list. A top-k or loop plan does neither, and its rows keep
        // each column under its merged-row key. So an entry that is renamed
        // or evaluated takes a tail, which writes it under its output name.
        let names_output = body.projection().iter().any(|p| {
            matches!(
                p,
                Projection::Computed { .. } | Projection::CpComputed { .. }
            )
        });
        // An inner entry that is renamed or evaluated reads a key other than
        // its name. A join projection emits it under its bare alias, where a
        // reader over the join's rows never finds it, so a tail projects it.
        let renames_inner = body
            .inner_list()
            .iter()
            .any(|p| matches!(p, Projection::Computed { .. }));
        let direct = match &body {
            // A join evaluates no entry beside a star.
            LateralBody::Join(_) => !renames_inner && !star_beside_evaluated(body.projection()),
            LateralBody::TopK(_) | LateralBody::Loop(_) => {
                !names_output && !renames_inner && joined.is_empty()
            }
        };
        let reads_rows = laterals.read_from_rows(body.projection());
        if !distinct && direct && !reads_rows && window_functions.is_empty() {
            let projection = body.projection().to_vec();
            return Ok(body.into_plan(projection, joined));
        }
        // The tail reads the merged rows, so its SELECT list names their
        // fields by qualifier.
        let projection = laterals.split_stars(cp_entries_over_merged_rows(
            convert_windowed_projection(&self.select.projection, &joined_scope)?,
        ));
        let body_projection = projection
            .iter()
            .filter(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
            .cloned()
            .collect();
        let projection = laterals.list_columns(projection);
        let input = body.into_plan(body_projection, Vec::new());
        Ok(SqlPlan::Subquery {
            input: Box::new(input),
            filters: joined,
            projection,
            window_functions,
            sort_keys: Vec::new(),
            offset: 0,
            distinct,
            limit: None,
        })
    }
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
    // A subquery has no expression form, so a predicate that holds one is
    // never the literal `true`.
    let always_true = !holds_subquery(predicate)
        && matches!(
            convert_expr(predicate, &ColumnScope::Relations(scope))?,
            SqlExpr::Literal(SqlValue::Bool(true))
        );
    Ok((!always_true).then_some(predicate))
}
