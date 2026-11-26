// SPDX-License-Identifier: Apache-2.0

//! ORDER BY entry point.
//!
//! Maps an ORDER BY clause to either sort keys on the existing scan plan or
//! a search-shaped plan (`VectorSearch`, `TextSearch`, `HybridSearch`) when
//! the leading sort expression matches a registered `SearchTrigger`.

use sqlparser::ast;

use super::aliases::{resolve_order_by_target, select_output_aliases};
use super::computed_alias::sort_by_computed_expressions;
use super::triggers::{SortSearch, try_extract_sort_search};
use crate::error::Result;
use crate::functions::registry::FunctionRegistry;
use crate::planner::agg_bind::{BindName, bind_aggregate_calls};
use crate::planner::select::post_process::post_process;
use crate::planner::sort::{sort_ascending, sort_nulls_first};
use crate::resolver::ColumnScope;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::resolver::expr::convert_expr;
use crate::types::*;

/// Apply ORDER BY, detecting search-triggering sort expressions.
///
/// `select_items` is the raw SELECT list from the AST. It is required so
/// that an ORDER BY referencing an alias (`ORDER BY score DESC` where the
/// SELECT carries `rrf_score(...) AS score`) can be resolved back to the
/// underlying function call before the search-trigger check runs. Without
/// this resolution the search trigger would only fire when the literal
/// function call appears in ORDER BY — a shape no SQL author would write
/// when the same expression is also being projected.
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
        Some(SortSearch::Ranked(search_plan)) => return Ok(search_plan),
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
            let sort_scope = scope.with_output_names(select_output_aliases(select_items));
            let mut keys = vec![SortKey {
                expr: SqlExpr::Column {
                    table: None,
                    name: alias,
                },
                ascending: sort_ascending(&first.options)?,
                nulls_first: sort_nulls_first(&first.options)?,
            }];
            for o in &exprs[1..] {
                keys.push(SortKey {
                    expr: convert_expr(&o.expr, &ColumnScope::Relations(&sort_scope))?,
                    ascending: sort_ascending(&o.options)?,
                    nulls_first: sort_nulls_first(&o.options)?,
                });
            }
            return post_process(scored, keys, None, 0);
        }
        None => {}
    }

    // After GROUP BY, an ORDER BY term may name an aggregate — projected or
    // not — or compute over one. Those values exist only once the groups are
    // finalized, so each call is bound to the column it lands in and any
    // aggregate the sort alone introduces joins the computed list.
    let mut bound_aggregates: Option<Vec<AggregateExpr>> = None;
    let sort_keys: Vec<SortKey> = if let SqlPlan::Aggregate {
        aggregates,
        group_by,
        ..
    } = plan
    {
        let mut extended = aggregates.clone();
        // A sort-only aggregate reads the aggregate's input rows. Over a
        // join those are the merged rows, keyed `qualifier.column`, while the
        // sort keys read the group rows, keyed by bare column name.
        let input_scope = match scope.column_naming() {
            ColumnNaming::OutputRow => scope.clone().with_column_naming(ColumnNaming::JoinRow),
            ColumnNaming::AsWritten | ColumnNaming::JoinRow | ColumnNaming::JoinWriteRow => {
                scope.clone()
            }
        };
        // ORDER BY sorts after aggregates are renamed to their user aliases,
        // so each key must address the output name. Binding runs to
        // completion first: a sort-only aggregate appends to `extended`, and
        // the name it lands in has to be in scope when the key converts.
        let bound: Vec<ast::Expr> = exprs
            .iter()
            .map(|o| {
                bind_aggregate_calls(
                    &o.expr,
                    select_items,
                    &mut extended,
                    functions,
                    BindName::Output,
                    &input_scope,
                )
            })
            .collect::<Result<Vec<_>>>()?;
        let output_names: Vec<String> = extended
            .iter()
            .map(|a| a.alias.clone())
            .chain(select_output_aliases(select_items))
            .collect();
        let sort_scope = scope.with_output_names(output_names.iter().cloned());
        // The GROUP BY keys name the aggregate's input fields, so a sort key
        // is compared with them in that naming.
        let key_scope = input_scope.with_output_names(output_names.iter().cloned());
        let keys = exprs
            .iter()
            .zip(&bound)
            .map(|(o, expr)| {
                let converted = convert_expr(expr, &ColumnScope::Relations(&sort_scope))?;
                let key_form = convert_expr(expr, &ColumnScope::Relations(&key_scope))?;
                Ok(SortKey {
                    expr: computed_group_key_ref(converted, &key_form, group_by),
                    ascending: sort_ascending(&o.options)?,
                    nulls_first: sort_nulls_first(&o.options)?,
                })
            })
            .collect::<Result<Vec<_>>>()?;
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
        let sort_scope = scope.with_output_names(select_output_aliases(select_items));
        exprs
            .iter()
            .map(|o| {
                Ok(SortKey {
                    expr: convert_expr(&o.expr, &ColumnScope::Relations(&sort_scope))?,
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
            sort_keys: sort_by_computed_expressions(sort_keys, projection, window_functions)?,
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
                sort_keys: sort_by_computed_expressions(
                    sort_keys,
                    &lookup.projection,
                    &lookup.window_functions,
                )?,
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
            sort_keys,
        }),
        // A timeseries scan carries its own sort keys: the engine returns
        // rows in the order it finds them (memtable, then partitions), which
        // is not the order the client asked for. Dropping the sort here would
        // silently answer `ORDER BY ts DESC` with ascending rows.
        SqlPlan::TimeseriesScan(TimeseriesScanPlan {
            collection,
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
            Ok(SqlPlan::TimeseriesScan(TimeseriesScanPlan {
                collection: collection.clone(),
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
        // A tail over a join's merged rows sorts them before it projects,
        // so it takes the keys itself. A second tail would read rows the
        // first one already narrowed.
        SqlPlan::Subquery {
            input,
            filters,
            projection,
            window_functions,
            sort_keys: own_keys,
            offset: 0,
            distinct,
            limit: None,
        } if own_keys.is_empty() && reads_joined_rows(input) => Ok(SqlPlan::Subquery {
            input: input.clone(),
            filters: filters.clone(),
            projection: projection.clone(),
            window_functions: window_functions.clone(),
            sort_keys,
            offset: 0,
            distinct: *distinct,
            limit: None,
        }),
        // The clause is non-empty here (`exprs` was checked above), so these
        // keys were asked for. A variant with no slot to hold them must not
        // pass through unchanged — that answers the query in whatever order
        // the engine happened to produce. Sort its rows in a post-processing
        // tail instead.
        other => post_process(other.clone(), sort_keys, None, 0),
    }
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

/// `expr` as a reference to the group-row column of the computed GROUP BY key
/// it equals, else unchanged.
///
/// A finalized group row carries a computed key (`time_bucket('1 hour', ts)`)
/// under its `group_{index}` row name, and none of the input columns the
/// expression reads. Evaluating the expression over the group row reads
/// NULL, so the sort key reads the key's column instead. `SqlExpr` has no
/// `PartialEq`, so the match compares the `Debug` rendering. Both sides pass
/// through `convert_expr`, so equal expressions render identically.
///
/// `key_form` is the same key converted in the naming of the aggregate's
/// input rows, the naming the GROUP BY keys carry. Over a join that naming
/// keeps each qualifier, while `expr` names the group row's bare fields.
fn computed_group_key_ref(expr: SqlExpr, key_form: &SqlExpr, group_by: &[SqlExpr]) -> SqlExpr {
    if matches!(key_form, SqlExpr::Column { .. }) {
        return expr;
    }
    let rendered = format!("{key_form:?}");
    match group_by
        .iter()
        .position(|key| format!("{key:?}") == rendered)
    {
        Some(index) => SqlExpr::Column {
            table: None,
            name: crate::planner::agg_naming::computed_group_key_name(index),
        },
        None => expr,
    }
}
