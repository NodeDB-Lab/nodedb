// SPDX-License-Identifier: Apache-2.0

//! Single SELECT statement planning (no UNION, no CTE wrapper).

use sqlparser::ast::{self, Select};

use super::array_from::try_plan_array_from;
use super::derived_from::try_plan_derived_from;
use super::grouped_scalars::{GroupedScalars, plan_grouped_scalars};
use super::helpers::convert_where_to_filters_with_catalog;
use super::query_tail::QueryTail;
use super::subquery_wrap::wrap_where_and_select_joins;
use super::where_search::{SearchBodyClauses, refuse_dropped_clauses, try_extract_where_search};
use crate::error::{Result, SqlError};
use crate::functions::registry::FunctionRegistry;
use crate::planner::ast_helpers::{single_table_qualifiers, strip_single_table_qualifiers};
use crate::planner::join::distinct_on::{SelectDistinct, select_distinct};
use crate::planner::subquery::{SelectListQuery, SelectListScalars, extract_select_list_scalars};
use crate::planner::window::convert_windowed_projection;
use crate::resolver::columns::{ColumnNaming, TableScope};
use crate::temporal::TemporalScope;
use crate::types::*;

/// A planned SELECT body and the column namespace it resolved against.
pub(in crate::planner::select) struct PlannedSelect {
    pub plan: SqlPlan,
    pub scope: TableScope,
}

/// Plan a single SELECT statement (no UNION, no CTE wrapper).
///
/// `tail` carries the enclosing query's ORDER BY / LIMIT so the base scan can
/// be built with them in place — see [`QueryTail`] for why the engine rules
/// need them before `plan_scan` runs.
///
/// `statement_output` says whether this SELECT produces the statement's
/// result rows. Only such a SELECT list may hold a Control-Plane-computed
/// item; the flag lands on the scope, and every clause reads it from there.
pub(super) fn plan_select(
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
    tail: &QueryTail<'_>,
    statement_output: bool,
) -> Result<PlannedSelect> {
    super::select_into::refuse_select_into(select)?;
    // WHERE and GROUP BY run before the rows group, so every FROM shape
    // refuses an aggregate there.
    super::aggregate_placement::refuse_pre_group_aggregates(select, functions)?;
    // A window call over groups has no rows to run over.
    super::grouped_windows::refuse_grouped_windows(select, tail.order_by, functions)?;
    super::window_placement::refuse_misplaced_windows(select, tail.order_by)?;
    // A constant WHERE is boolean, whatever the FROM shape.
    let typed = super::where_type::typed_where(select, catalog, functions)?;
    let plain = crate::planner::lateral::plain::with_plain_laterals(
        typed.as_ref(),
        catalog,
        functions,
        temporal,
    );
    let select = plain.as_ref();

    // 0. Intercept array table-valued functions before catalog resolution
    //    so a name like `ARRAY_SLICE` is not looked up as a collection.
    if let Some(planned) =
        try_plan_array_from(select, catalog, functions, temporal, tail, statement_output)?
    {
        return Ok(planned);
    }

    // 0.5. Derived FROM subquery: `FROM (SELECT ...) AS t`.
    //
    // Plan the inner subquery first, then desugar into a synthetic CTE
    // so the outer SELECT — which may reference `t` like any other
    // relation — plans against a catalog that resolves the alias to a
    // schemaless source. Until this branch existed the resolver
    // dropped non-LATERAL derived factors silently, the scope ended
    // up empty, and the planner errored with "multi-table FROM
    // without JOIN".
    if let Some(planned) =
        try_plan_derived_from(select, catalog, functions, temporal, tail, statement_output)?
    {
        return Ok(planned);
    }

    // 1. Resolve FROM tables.
    let scope = TableScope::resolve_from(catalog, functions, temporal, &select.from)?;
    let scope = if statement_output {
        scope.as_statement_output()
    } else {
        scope
    };

    // 2. Handle constant queries (no FROM clause): SELECT 1, SELECT 'hello', etc.
    if select.from.is_empty() {
        return super::constant_select::plan_constant_select(
            super::constant_select::ConstantSelect {
                select,
                catalog,
                functions,
                temporal,
                order_by: tail.order_by,
            },
            scope,
        );
    }

    // 3. Check for JOINs, including LATERAL and comma items.
    if let Some(plan) = try_plan_join(select, &scope, catalog, functions, temporal, tail.order_by)?
    {
        let naming = joined_rows_naming(&plan);
        return Ok(PlannedSelect {
            plan,
            scope: scope.with_column_naming(naming),
        });
    }

    // 4. Single-table query.
    // Cloned rather than borrowed: `scope` moves into the returned
    // `PlannedSelect` while this relation is still in use.
    let single = scope
        .single_table()
        .cloned()
        .ok_or_else(|| SqlError::Unsupported {
            detail: "multi-table FROM without JOIN".into(),
        })?;
    let table = &single;

    // For a single table the column qualifier (`t.` or its alias) is always
    // redundant, so strip it from the projection, WHERE, and GROUP BY here —
    // before it can become a literal `"t.col"` field-lookup string that
    // silently matches zero rows / projects an empty value. The table answers
    // to its alias when it has one, else to its name, since an alias hides
    // the name. Any other qualifier becomes a typed error. This
    // is scoped to the single-table branch only: the JOIN path (handled above
    // by `try_plan_join`) deliberately keeps qualifiers for merged-document
    // evaluation and is never reached here.
    let valid_qualifiers = single_table_qualifiers(table);
    let normalized_select = strip_single_table_qualifiers(select, &valid_qualifiers)?;
    let select = &normalized_select;

    // 4. Extract subqueries from WHERE and rewrite them as joins. The rest
    // of WHERE resolves a scalar subquery's value by its name.
    let (subquery_joins, effective_where, where_scope, where_scalars) =
        if let Some(expr) = &select.selection {
            let extraction = crate::planner::subquery::extract_subqueries(
                expr, &scope, catalog, functions, temporal,
            )?;
            (
                extraction.joins,
                extraction.remaining_where,
                extraction.where_scope,
                extraction.scalar_count,
            )
        } else {
            (Vec::new(), None, scope.clone(), 0)
        };

    // 4b. Scalar subqueries in the SELECT list join above the rows WHERE
    // keeps. Each item reads its scalar's value by the working qualifier,
    // which only `item_scope` resolves.
    let mut select_scalars = extract_select_list_scalars(SelectListQuery {
        items: &select.projection,
        outer: &scope,
        first_index: where_scalars,
        catalog,
        functions,
        temporal,
    })?;
    let item_scope = match &select_scalars {
        Some(scalars) => scalars.item_scope(&scope)?,
        None => scope.clone(),
    };
    let scalar_select;
    let select = match &select_scalars {
        Some(scalars) => {
            scalar_select = with_projection(select, scalars.items.clone());
            &scalar_select
        }
        None => select,
    };

    // 5. Convert remaining WHERE filters. When a WHERE clause is present the
    // projection is converted here (needed for WHERE-search detection) and
    // cached so step 7 doesn't redo the same conversion.
    // Qualifiers were already stripped from `select` (and thus from
    // `effective_where`) by `strip_single_table_qualifiers` above, so the
    // WHERE expr here carries only bare column names.
    let mut cached_projection = None;
    let filters = match &effective_where {
        Some(expr) => {
            // Check for search-triggering functions in WHERE. The resolved
            // SELECT target list is threaded through so the search plan
            // self-describes its output columns.
            let where_projection = convert_windowed_projection(&select.projection, &item_scope)?;
            if let Some(plan) =
                try_extract_where_search(expr, table, catalog, functions, &where_projection)?
            {
                let mut plan = plan;
                super::relation_leaf::refuse_leaf_over_statement_relation(&plan, catalog)?;
                plan.set_search_temporal(temporal);
                refuse_dropped_clauses(
                    &plan,
                    SearchBodyClauses {
                        has_subqueries: !subquery_joins.is_empty() || select_scalars.is_some(),
                        aggregates: has_aggregation(select, functions),
                        distinct: !matches!(select_distinct(select)?, SelectDistinct::None),
                        windows: !crate::planner::window::extract_window_functions(
                            select,
                            functions,
                            &item_scope,
                        )?
                        .is_empty(),
                    },
                )?;
                return Ok(PlannedSelect { plan, scope });
            }
            cached_projection = Some(where_projection);
            convert_where_to_filters_with_catalog(expr, &where_scope, catalog)?
        }
        None => Vec::new(),
    };

    // 6. Check for GROUP BY / aggregation.
    if has_aggregation(select, functions) {
        // The value a scalar inside an aggregate call holds joins to the rows
        // the aggregate reads.
        let first_having_index =
            where_scalars + select_scalars.as_ref().map_or(0, SelectListScalars::count);
        let argument_joins = select_scalars
            .as_mut()
            .map_or_else(Vec::new, |s| std::mem::take(&mut s.input_joins));
        let input_joins = !subquery_joins.is_empty() || !argument_joins.is_empty();
        let time_key = if matches!(table.info.engine, EngineType::Timeseries) {
            catalog.timeseries_time_key(nodedb_types::DatabaseId::DEFAULT, &table.name)?
        } else {
            None
        };
        // A subquery join below the aggregate emits merged rows keyed
        // `qualifier.column`. The keys and arguments then read those keys.
        let input_scope = if input_joins {
            item_scope.clone().with_column_naming(ColumnNaming::JoinRow)
        } else {
            scope.clone()
        };
        // The groups plan with NULL in each scalar's place. The scalars join
        // above the groups.
        let grouped_select;
        let agg_select = match &select_scalars {
            Some(scalars) => {
                grouped_select = with_projection(select, scalars.null_items.clone());
                &grouped_select
            }
            None => select,
        };
        let planned_agg = crate::planner::aggregate::plan_aggregate(
            crate::planner::aggregate::AggregateQuery {
                select: agg_select,
                order_by: tail.order_by,
                table,
                filters: &filters,
                scope: &input_scope,
                catalog,
                temporal: &temporal,
                input_joins,
                first_having_index,
                time_key,
            },
            functions,
        )?;
        let mut plan = planned_agg.plan;
        let having_joins = planned_agg.having_joins;
        let having_filters = planned_agg.having_filters;

        // Every WHERE subquery join belongs below the aggregate, so WHERE
        // drops rows before grouping. A scalar cross join attaches its value
        // there, and the comparison against it runs on the joined rows.
        if let SqlPlan::Aggregate { input, .. } = &mut plan {
            let base_input = std::mem::replace(
                input,
                Box::new(SqlPlan::ConstantResult {
                    columns: Vec::new(),
                    values: Vec::new(),
                    cast_types: Vec::new(),
                    volatile: false,
                }),
            );
            **input = wrap_where_and_select_joins(*base_input, subquery_joins, argument_joins);
        }
        // Over merged input rows the group rows name each field by its output
        // name, as the group rows of a join do. The query's ORDER BY and its
        // computed items read the rows in the same naming.
        let group_scope = if input_joins {
            scope.clone().with_column_naming(ColumnNaming::OutputRow)
        } else {
            scope
        };
        let plan = if select_scalars.is_some() || !having_joins.is_empty() {
            let scalars = select_scalars
                .unwrap_or_else(|| SelectListScalars::without_scalars(&select.projection));
            crate::planner::group_pk_dep::expand_scalar_outer_deps(
                &mut plan,
                &having_joins,
                &input_scope,
                &temporal,
            );
            crate::planner::group_pk_dep::expand_scalar_outer_deps(
                &mut plan,
                &scalars.joins,
                &input_scope,
                &temporal,
            );
            plan_grouped_scalars(GroupedScalars {
                grouped: plan,
                scalars,
                having_joins,
                having_filters,
                order_by: tail.order_by,
                distinct: select_distinct(select)?,
                functions,
                scope: &group_scope,
            })?
        } else {
            plan
        };
        return Ok(PlannedSelect {
            plan,
            scope: group_scope,
        });
    }
    let select_joins = select_scalars.map_or_else(Vec::new, |scalars| scalars.joins);
    let joined = !subquery_joins.is_empty() || !select_joins.is_empty();

    // 7. Convert projection (reuse the WHERE-search conversion if we already
    // did it in step 5, to avoid converting the same projection twice).
    let projection = match cached_projection {
        Some(p) => p,
        None => convert_windowed_projection(&select.projection, &item_scope)?,
    };

    // 8. Convert window functions (SELECT with OVER).
    let window_functions =
        crate::planner::window::extract_window_functions(select, functions, &item_scope)?;

    // 8b. DISTINCT ON ranks the stored rows before the SELECT list narrows
    // them, so it plans its own scan.
    let distinct = select_distinct(select)?;
    if let SelectDistinct::On(on) = distinct {
        let (plan, scope) = super::distinct_on_scan::plan_scan_distinct_on(
            super::distinct_on_scan::ScanDistinctOn {
                table,
                filters,
                projection,
                select,
                functions,
                window_functions,
                subquery_joins,
                select_joins,
                on,
                order_by: tail.order_by,
                scope: &item_scope,
                temporal,
                qualifiers: &valid_qualifiers,
            },
        )?;
        return Ok(PlannedSelect { plan, scope });
    }

    // 8c. Subqueries join around the scan, and WHERE's drop rows. A window
    // reads only the rows WHERE keeps, so it evaluates over the join's rows.
    // An evaluated entry, and a column beside a star, project there too: the
    // join keys each field `<table>.<column>`, as the tail does. DISTINCT
    // reads the projected rows, so it removes duplicates in that tail.
    if joined
        && (!window_functions.is_empty()
            || crate::planner::cp_projection::reads_merged_rows(&projection)
            || matches!(distinct, SelectDistinct::All))
    {
        let (plan, scope) = super::joined_windows::plan_windows_over_joined_rows(
            super::joined_windows::WindowsOverJoinedRows {
                select,
                functions,
                scope: &item_scope,
                table,
                filters,
                subquery_joins,
                select_joins,
                distinct: matches!(distinct, SelectDistinct::All),
                temporal,
            },
        )?;
        return Ok(PlannedSelect { plan, scope });
    }

    // 9. Build base scan plan.
    let scan_projection = if joined {
        Vec::new()
    } else {
        projection.clone()
    };

    // The enclosing query's ORDER BY / LIMIT are resolved here, before
    // `plan_scan`, because the engine rules decide the access path from them:
    // the document index-lookup rewrite must decline when a sort is requested,
    // and must carry the real row bound rather than a default. `apply_order_by`
    // and `apply_limit` re-derive the same values on the finished plan and
    // overwrite these fields with an identical result.
    //
    // A scan that is about to be wrapped in subquery joins takes neither:
    // ordering and bounding the join's input instead of its output would
    // answer the query from the wrong rows. Those clauses land on the join
    // itself downstream — the same reason `scan_projection` is empty here.
    let (sort_keys, limit, offset) = if joined {
        (Vec::new(), None, 0)
    } else {
        let (limit, offset) = tail.limit_offset()?;
        // ORDER BY resolves against the output names the SELECT list
        // introduces as well as the input columns.
        let order_scope = scope.with_output_names(super::select_output_aliases(&select.projection));
        (tail.sort_keys(&order_scope)?, limit, offset)
    };

    let rules = crate::engine_rules::resolve_engine_rules(table.info.engine);
    let plan = rules.plan_scan(crate::engine_rules::ScanParams {
        collection: table.name.clone(),
        alias: table.alias.clone(),
        filters,
        projection: scan_projection,
        sort_keys,
        limit,
        offset,
        distinct: matches!(distinct, SelectDistinct::All),
        window_functions,
        indexes: table.info.indexes.clone(),
        temporal,
        bitemporal: table.info.bitemporal,
        has_auto_tier: table.info.has_auto_tier,
    })?;

    // 10. Wrap with the WHERE subquery joins (semi/anti/cross), then the
    // SELECT-list scalar joins above the rows they keep.
    let mut plan = wrap_where_and_select_joins(plan, subquery_joins, select_joins);

    if let SqlPlan::Join {
        projection: ref mut join_projection,
        ..
    } = plan
    {
        *join_projection = projection;
    }

    Ok(PlannedSelect { plan, scope })
}

/// `select` with its SELECT list replaced by `items`.
pub(crate) fn with_projection(select: &Select, items: Vec<ast::SelectItem>) -> Select {
    let mut out = select.clone();
    out.projection = items;
    out
}

/// Whether a SELECT groups its rows: GROUP BY, HAVING, or an aggregate call
/// in its SELECT list. A HAVING with no GROUP BY makes the rows one group,
/// as in PostgreSQL.
pub(crate) fn has_aggregation(select: &Select, functions: &FunctionRegistry) -> bool {
    let group_by_non_empty = match &select.group_by {
        ast::GroupByExpr::All(_) => true,
        ast::GroupByExpr::Expressions(exprs, _) => !exprs.is_empty(),
    };
    if group_by_non_empty || select.having.is_some() {
        return true;
    }
    for item in &select.projection {
        if let ast::SelectItem::UnnamedExpr(expr) | ast::SelectItem::ExprWithAlias { expr, .. } =
            item
            && crate::aggregate_walk::contains_aggregate(expr, functions)
        {
            return true;
        }
    }
    false
}

/// How ORDER BY names the fields of the rows a join plan emits.
///
/// A join and a LATERAL join emit merged rows keyed `qualifier.column`, as
/// does a tail over one. An aggregate over a join emits group rows keyed by
/// bare column name.
pub(super) fn joined_rows_naming(plan: &SqlPlan) -> ColumnNaming {
    if matches!(plan, SqlPlan::Aggregate { .. }) {
        ColumnNaming::OutputRow
    } else {
        ColumnNaming::JoinRow
    }
}

/// Dispatch to the JOIN planner if the FROM contains joins.
fn try_plan_join(
    select: &Select,
    scope: &TableScope,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
    order_by: Option<&ast::OrderBy>,
) -> Result<Option<SqlPlan>> {
    // Comma items fold into one join chain first.
    let folded = super::comma_from::normalise_comma_from(select, scope)?;
    let select = folded.as_ref().unwrap_or(select);
    if select.from.len() != 1 {
        return Ok(None);
    }
    let from = &select.from[0];
    if from.joins.is_empty() {
        return Ok(None);
    }
    crate::planner::join::plan_join_from_select(
        select, scope, catalog, functions, temporal, order_by,
    )
}
