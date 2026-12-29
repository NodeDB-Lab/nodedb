// SPDX-License-Identifier: Apache-2.0

//! ORDER BY entry point.
//!
//! Maps an ORDER BY clause to either sort keys on the existing scan plan or
//! a search-shaped plan (`VectorSearch`, `TextSearch`, `HybridSearch`) when
//! the leading sort expression matches a registered `SearchTrigger`.

use sqlparser::ast;

use super::aliases::{order_by_output_names, resolve_order_by_target};
use super::computed_alias::{sort_by_computed_expressions, substitute_scalar_order_keys};
use super::group_keys::group_row_exprs;
use super::triggers::{SortSearch, try_extract_sort_search};
use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_naming::{aggregate_row_name, group_key_row_names};
use crate::planner::ast_helpers::single_table_qualifiers;
use crate::planner::column_qualifiers::unqualify_columns;
use crate::planner::select::post_process::post_process;
use crate::planner::sort::{sort_ascending, sort_nulls_first};
use crate::resolver::ColumnScope;
use crate::resolver::columns::TableScope;
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// Apply ORDER BY, detecting search-triggering sort expressions.
///
/// `select_items` is the raw SELECT list from the AST so `ORDER BY score DESC`
/// resolves aliases (e.g. `rrf_score(...) AS score`) before trigger checks.
pub(in crate::planner::select) fn apply_order_by(
    plan: &SqlPlan,
    order_by: &ast::OrderBy,
    functions: &FunctionRegistry,
    select_items: &[ast::SelectItem],
    scope: &TableScope,
) -> Result<SqlPlan> {
    let exprs = match &order_by.kind {
        ast::OrderByKind::Expressions(exprs) => exprs,
        ast::OrderByKind::All(_) => return Ok(plan.clone()),
    };

    if exprs.is_empty() {
        return Ok(plan.clone());
    }

    // Two resolution rules apply before the trigger check:
    //   (a) Bare-identifier ORDER BY → look up the alias in the SELECT
    //       projection and substitute the underlying expression.
    //   (b) Literal function-call ORDER BY → also check the SELECT for the
    //       same call under an alias, and propagate that alias.
    let first = &exprs[0];
    let (resolved_expr, score_alias) = resolve_order_by_target(&first.expr, select_items);
    match try_extract_sort_search(
        resolved_expr,
        plan,
        functions,
        score_alias.as_deref(),
        scope.single_table(),
    )? {
        Some(SortSearch::Ranked(mut search_plan)) => {
            let (fast_ascending, default_col, clear_top_k) = match search_plan {
                SqlPlan::HybridSearch(_) | SqlPlan::HybridSearchTriple(_) => {
                    (false, "rrf_score", false)
                }
                SqlPlan::VectorSearch { .. } => (true, "distance", true),
                SqlPlan::SparseSearch { .. } => (false, "distance", true),
                _ => return Ok(search_plan),
            };
            let ascending = sort_ascending(&first.options)?;
            let _ = sort_nulls_first(&first.options)?;
            if ascending == fast_ascending && exprs.len() == 1 {
                return Ok(search_plan);
            }
            if clear_top_k {
                match &mut search_plan {
                    SqlPlan::VectorSearch { top_k, .. } | SqlPlan::SparseSearch { top_k, .. } => {
                        *top_k = None
                    }
                    _ => {}
                }
            }
            let score_col = score_alias.unwrap_or_else(|| default_col.to_string());
            return post_process_score_order(search_plan, score_col, exprs, select_items, scope);
        }
        // The leading key sorts by the score column the plan carries. The
        // rest convert as plain sort keys.
        //
        // A row the index does not hold scores `null`. Its key takes the
        // NULL placement of every other ORDER BY key: last ascending, first
        // descending, unless the clause names `NULLS FIRST` / `NULLS LAST`.
        Some(SortSearch::Scored {
            plan: scored,
            alias,
        }) => {
            return post_process_score_order(scored, alias, exprs, select_items, scope);
        }
        None => {}
    }

    // After GROUP BY, an ORDER BY term can name an aggregate, projected or
    // not, or compute over one. Any aggregate the sort alone introduces
    // joins the computed list.
    let mut bound_aggregates: Option<Vec<AggregateExpr>> = None;
    let sort_keys: Vec<SortKey> = if let SqlPlan::Aggregate {
        aggregates,
        group_by,
        ..
    } = plan
    {
        // The executor sorts group rows that key each value by row name, so
        // a sort on an aggregate's alias reads the aggregate's own row key.
        let row_names: Vec<String> = group_key_row_names(group_by);
        let mut extended = aggregates.clone();
        for aggregate in &mut extended {
            aggregate.alias = aggregate_row_name(&aggregate.alias, &row_names);
        }
        let converted = group_row_exprs(
            exprs.iter().map(|o| &o.expr),
            &mut extended,
            group_by,
            select_items,
            functions,
            scope,
        )?;
        let keys = exprs
            .iter()
            .zip(converted)
            .map(|(o, expr)| {
                Ok(SortKey {
                    expr,
                    ascending: sort_ascending(&o.options)?,
                    nulls_first: sort_nulls_first(&o.options)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        // The plan keeps each SELECT alias.
        for (bound, aggregate) in extended.iter_mut().zip(aggregates.iter()) {
            bound.alias.clone_from(&aggregate.alias);
        }
        bound_aggregates = Some(extended);
        keys
    } else if let SqlPlan::TimeseriesScan(TimeseriesScanPlan {
        aggregates,
        bucket_interval_ms,
        ..
    }) = plan
        && (!aggregates.is_empty() || *bucket_interval_ms > 0)
    {
        super::timeseries_native::native_timeseries_sort_keys(
            exprs,
            aggregates,
            select_items,
            functions,
            scope,
        )?
    } else {
        let sort_scope = scope.with_output_names(order_by_output_names(select_items));
        exprs
            .iter()
            .map(|o| {
                let mut expr = convert_expr(&o.expr, &ColumnScope::Relations(&sort_scope))?;
                crate::planner::select::vector_metric::rewrite_scalar_vector_distance_in_expr(
                    &mut expr,
                    &sort_scope,
                );
                Ok(SortKey {
                    expr,
                    ascending: sort_ascending(&o.options)?,
                    nulls_first: sort_nulls_first(&o.options)?,
                })
            })
            .collect::<Result<_>>()?
    };

    match plan {
        SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
            ..
        } => Ok(SqlPlan::Scan {
            collection: collection.clone(),
            alias: alias.clone(),
            engine: *engine,
            filters: filters.clone(),
            projection: projection.clone(),
            sort_keys: one_relation_keys(
                sort_by_computed_expressions(sort_keys, projection, window_functions)?,
                scope,
            ),
            limit: *limit,
            offset: *offset,
            distinct: *distinct,
            window_functions: window_functions.clone(),
            temporal: *temporal,
        }),
        // An index lookup carries its own sort keys: its handler orders the
        // matched rows before the row bound cuts them, so it takes no tail
        // that sorts and cuts a second time.
        SqlPlan::DocumentIndexLookup(lookup) => {
            Ok(SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan {
                sort_keys: one_relation_keys(
                    sort_by_computed_expressions(
                        sort_keys,
                        &lookup.projection,
                        &lookup.window_functions,
                    )?,
                    scope,
                ),
                ..lookup.clone()
            }))
        }
        // ORDER BY applied to a GROUP BY result: stash the sort keys
        // on the Aggregate plan; the executor sorts the finalized
        // group rows before returning. Without this branch the sort
        // is silently dropped — every `… GROUP BY x ORDER BY x` query
        // comes back in hash-map iteration order, which is a
        // data-correctness bug for any downstream consumer.
        SqlPlan::Aggregate {
            input,
            group_by,
            group_by_aliases,
            output_order,
            aggregates,
            having,
            limit,
            grouping_sets,
            ..
        } => Ok(SqlPlan::Aggregate {
            input: input.clone(),
            group_by: group_by.clone(),
            group_by_aliases: group_by_aliases.clone(),
            output_order: output_order.clone(),
            aggregates: bound_aggregates.unwrap_or_else(|| aggregates.clone()),
            having: having.clone(),
            limit: *limit,
            grouping_sets: grouping_sets.clone(),
            sort_keys: one_relation_keys(sort_keys, scope),
        }),
        // A timeseries scan carries its own sort keys: the engine returns
        // rows in the order it finds them (memtable, then partitions), which
        // is not the order the client asked for. Dropping the sort here would
        // silently answer `ORDER BY ts DESC` with ascending rows.
        SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection,
            alias,
            time_range,
            bucket_interval_ms,
            group_by,
            aggregates,
            filters,
            having,
            projection,
            gap_fill,
            limit,
            tiered,
            temporal,
            output,
            group_keys,
            ..
        }) => {
            // A raw scan sorts before it evaluates the SELECT list. A grouped
            // scan sorts its finished groups, which carry each alias.
            let sort_keys = if aggregates.is_empty() && *bucket_interval_ms == 0 {
                sort_by_computed_expressions(sort_keys, projection, &[])?
            } else {
                sort_keys
            };
            let sort_keys = one_relation_keys(sort_keys, scope);
            Ok(SqlPlan::TimeseriesScan(TimeseriesScanPlan {
                collection: collection.clone(),
                alias: alias.clone(),
                time_range: *time_range,
                bucket_interval_ms: *bucket_interval_ms,
                group_by: group_by.clone(),
                aggregates: aggregates.clone(),
                filters: filters.clone(),
                having: having.clone(),
                projection: projection.clone(),
                gap_fill: gap_fill.clone(),
                limit: *limit,
                sort_keys,
                tiered: *tiered,
                temporal: *temporal,
                output: output.clone(),
                group_keys: group_keys.clone(),
            }))
        }
        // Cte wraps an inner outer plan; push ORDER BY into that outer
        // so derived-table queries (`SELECT … FROM (…) AS t ORDER BY …`)
        // honour the sort. inline_cte downstream merges the outer Scan
        // with the inner subquery plan; the sort_keys ride along.
        SqlPlan::Cte(CtePlan { definitions, outer }) => Ok(SqlPlan::Cte(CtePlan {
            definitions: definitions.clone(),
            outer: Box::new(apply_order_by(
                outer,
                order_by,
                functions,
                select_items,
                scope,
            )?),
        })),
        // A tail over a join's merged rows sorts them before it projects, so
        // it takes the keys itself. A second tail reads rows the first one
        // already narrowed. So does the `DISTINCT ON` tail over a tail that
        // ranks whole stored rows. A DISTINCT tail over a raw read keeps its
        // own shape: a tail around it sorts the kept rows.
        SqlPlan::Subquery {
            input,
            filters,
            projection,
            window_functions,
            sort_keys: own_keys,
            offset: 0,
            distinct,
            limit: None,
        } if own_keys.is_empty()
            && (reads_joined_rows(input) || ranks_stored_rows(input, *distinct)) =>
        {
            // A key on a computed alias sorts by the entry's expression, so
            // a bare key names a field the rows carry, never an alias.
            let sort_keys = sort_by_computed_expressions(sort_keys, projection, window_functions)?;
            let sort_keys = if reads_joined_rows(input) {
                sort_keys
            } else {
                one_relation_keys(sort_keys, scope)
            };
            Ok(SqlPlan::Subquery {
                input: input.clone(),
                filters: filters.clone(),
                projection: projection.clone(),
                window_functions: window_functions.clone(),
                sort_keys,
                offset: 0,
                distinct: *distinct,
                limit: None,
            })
        }
        // The clause is non-empty here (`exprs` was checked above), so these
        // keys were asked for. A variant with no slot to hold them must not
        // pass through unchanged — that answers the query in whatever order
        // the engine happened to produce. Sort its rows in a post-processing
        // tail instead.
        other => {
            let sort_keys = match other {
                SqlPlan::Join { projection, .. }
                | SqlPlan::Subquery { projection, .. }
                | SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
                | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) => {
                    substitute_scalar_order_keys(sort_keys, projection)?
                }
                _ => sort_keys,
            };
            let clears_merged = reads_joined_rows(other)
                && sort_keys
                    .iter()
                    .any(|key| !matches!(key.expr, SqlExpr::Column { .. }));
            let sort_keys = if clears_merged
                || (reads_joined_rows(other) && !projects_one_relation(other, scope))
            {
                sort_keys
            } else {
                one_relation_keys(sort_keys, scope)
            };
            post_process(other.clone(), sort_keys, None, 0)
        }
    }
}

/// Wrap a scored search plan in a post-processing sort keyed on `score_col`
/// followed by any secondary `ORDER BY` expressions.
fn post_process_score_order(
    plan: SqlPlan,
    score_col: String,
    exprs: &[ast::OrderByExpr],
    select_items: &[ast::SelectItem],
    scope: &TableScope,
) -> Result<SqlPlan> {
    let first = &exprs[0];
    let sort_scope = scope.with_output_names(order_by_output_names(select_items));
    let mut keys = vec![SortKey {
        expr: SqlExpr::Column {
            table: None,
            name: score_col,
        },
        ascending: sort_ascending(&first.options)?,
        nulls_first: sort_nulls_first(&first.options)?,
    }];
    for o in &exprs[1..] {
        let mut expr = convert_expr(&o.expr, &ColumnScope::Relations(&sort_scope))?;
        crate::planner::select::vector_metric::rewrite_scalar_vector_distance_in_expr(
            &mut expr,
            &sort_scope,
        );
        keys.push(SortKey {
            expr,
            ascending: sort_ascending(&o.options)?,
            nulls_first: sort_nulls_first(&o.options)?,
        });
    }
    post_process(plan, keys, None, 0)
}

/// `keys` over the rows of the one relation of `scope`, each qualifier that
/// names the relation dropped. Such rows key their fields by bare name.
///
/// The drop runs after the alias pass. A qualified key names the stored
/// column, so a SELECT alias of the same name never takes its place. A
/// scope over several relations returns `keys` unchanged.
fn one_relation_keys(mut keys: Vec<SortKey>, scope: &TableScope) -> Vec<SortKey> {
    let Some(table) = scope.single_table() else {
        return keys;
    };
    let names = single_table_qualifiers(table);
    for key in &mut keys {
        unqualify_columns(&mut key.expr, &names);
    }
    keys
}

/// Whether `plan` is a join over the one relation of `scope` that projects
/// its SELECT list. Only subquery joins join such a relation. The SELECT
/// list names its columns bare, so the projected rows key them bare.
fn projects_one_relation(plan: &SqlPlan, scope: &TableScope) -> bool {
    scope.single_table().is_some()
        && matches!(
            plan,
            SqlPlan::Join { projection, .. }
                if !projection.is_empty()
                    && !projection
                        .iter()
                        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
        )
}

/// Whether `plan` emits a join's merged rows: a join, a LATERAL join, or a
/// tail over one that passes every field through.
fn reads_joined_rows(plan: &SqlPlan) -> bool {
    if matches!(
        plan,
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)
    ) {
        return true;
    }
    if let SqlPlan::Subquery {
        input, projection, ..
    } = plan
    {
        return projection
            .iter()
            .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
            && reads_joined_rows(input);
    }
    false
}

/// Whether a tail over `input` keeps rows a `DISTINCT ON` ranking tail
/// numbered over whole stored rows. `distinct` is the outer tail's own flag.
fn ranks_stored_rows(input: &SqlPlan, distinct: bool) -> bool {
    !distinct && matches!(input, SqlPlan::Subquery { .. }) && reads_stored_rows(input)
}

/// Whether `plan` emits every stored field of one collection's rows: a read
/// with no SELECT list, or a tail over one that passes every field through.
fn reads_stored_rows(plan: &SqlPlan) -> bool {
    if let SqlPlan::Subquery {
        input, projection, ..
    } = plan
    {
        return projection
            .iter()
            .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
            && reads_stored_rows(input);
    }
    if let SqlPlan::Scan { projection, .. }
    | SqlPlan::PointGet { projection, .. }
    | SqlPlan::RangeScan(RangeScanPlan { projection, .. })
    | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { projection, .. }) = plan
    {
        return projection.is_empty();
    }
    // A raw timeseries read emits stored rows. A grouped one emits groups.
    if let SqlPlan::TimeseriesScan(TimeseriesScanPlan {
        projection,
        aggregates,
        bucket_interval_ms,
        group_by,
        ..
    }) = plan
    {
        return projection.is_empty()
            && aggregates.is_empty()
            && group_by.is_empty()
            && *bucket_interval_ms == 0;
    }
    false
}
