// SPDX-License-Identifier: Apache-2.0

//! SELECT-body search triggers and post-processing order.

use super::index_prefilter::apply_vector_index_prefilter;
use super::payload::apply_vector_payload;
use super::pk_prefilter::apply_vector_pk_prefilter;
use crate::error::Result;
use crate::functions::registry::{FunctionRegistry, SearchTrigger};
use crate::parser::normalize::normalize_ident;
use crate::planner::aggregate_cp_wrap::wrap_aggregate_cp_items;
use crate::planner::join::distinct_on::{SelectDistinct, select_distinct};
use crate::planner::search_tail::{
    HybridBaseCall, HybridMode, SelectSearchCall, lift_search_computed_with_calls,
};
use crate::planner::select::array_cell_geom::rewrite_cell_read_query;
use crate::planner::select::entry_ann::parse_ann_options;
use crate::planner::select::grouped_distinct::distinct_over_groups;
use crate::planner::select::helpers::{
    extract_column_name, extract_float, extract_float_array, extract_func_args,
    extract_string_literal, resolve_vector_search_metric,
};
use crate::planner::select::limit::apply_limit;
use crate::planner::select::order_by::{
    StarColumns, apply_order_by, check_distinct_order_by, expand_group_by_all,
    expand_grouped_stars, resolve_order_positions, resolve_select_positions,
    try_hybrid_from_projection,
};
use crate::planner::select::query_tail::QueryTail;
use crate::planner::select::relation_leaf::refuse_leaf_over_statement_relation;
use crate::planner::select::select_stmt::{has_aggregation, plan_select};
use crate::planner::select::text_call::{resolve_table_column, resolve_text_call};
use crate::planner::subquery::{holds_select_list_scalar, name_scalar_sort_keys};
use crate::resolver::columns::{ResolvedTable, TableScope};
use crate::temporal::TemporalScope;
use crate::types::{Projection, SqlCatalog, SqlDataType, SqlPlan};
use sqlparser::ast::{self, FunctionArgOperator, Query, Select};

pub(super) fn plan_select_query(
    query: &Query,
    select: &Select,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    temporal: TemporalScope,
    statement_output: bool,
) -> Result<SqlPlan> {
    // Cell geometry calls over an array cell read become spatial functions
    // before the SELECT body, its ORDER BY and its SELECT-list wrap plan.
    let rewritten = rewrite_cell_read_query(select, query.order_by.as_ref(), catalog, temporal)?;
    let (select, query_order_by) = match &rewritten {
        Some(rewrite) => (&rewrite.select, rewrite.order_by.as_ref()),
        None => (select, query.order_by.as_ref()),
    };
    // `ORDER BY 2`, `GROUP BY 2` and `DISTINCT ON (2)` name the second
    // SELECT-list column, and a `*` counts as the columns it lists. Each
    // positional key becomes that column before any plan reads the clause.
    // A `*` with no table expands to nothing, so it is refused before the
    // grouped expansion drops it.
    if select.from.is_empty() {
        crate::planner::select::constant_select::refuse_wildcard(&select.projection)?;
    }
    let mut stars = StarColumns::new(&select.from, catalog, functions, temporal);
    // A grouped SELECT lists a star's columns one by one, each a GROUP BY key.
    let expanded = expand_grouped_stars(select, functions, &mut stars)?;
    let select = &*expanded;
    // `GROUP BY ALL` groups by every SELECT-list item that holds no aggregate.
    let grouped_all = expand_group_by_all(select, functions, &mut stars)?;
    let select = &*grouped_all;
    let select_positioned = resolve_select_positions(select, &mut stars)?;
    let positioned = resolve_order_positions(query_order_by, &select.projection, &mut stars)?;
    let select = &*select_positioned;
    // A key that is an item holding a scalar subquery sorts by the item's
    // value, which the item projects under its alias.
    let named = positioned
        .as_deref()
        .and_then(|order_by| name_scalar_sort_keys(order_by, &select.projection));
    let named_select;
    let (select, query_order_by) = match &named {
        Some((order_by, items)) => {
            named_select = crate::planner::select::with_projection(select, items.clone());
            (&named_select, Some(order_by))
        }
        None => (select, positioned.as_deref()),
    };
    // ORDER BY / LIMIT belong to the query, not to its SELECT body,
    // but the scan planner needs them to pick an access path that can
    // honour them — so they travel down with the SELECT.
    let tail = QueryTail {
        order_by: query_order_by,
        limit_clause: &query.limit_clause,
        fetch: query.fetch.as_ref(),
    };
    let planned = plan_select(
        select,
        catalog,
        functions,
        temporal,
        &tail,
        statement_output,
    )?;
    let scope = planned.scope;
    let mut plan = planned.plan;
    // Snapshot the projection before ORDER BY transforms the plan,
    // in case `apply_order_by` converts a Scan into VectorSearch.
    let pre_order_by_projection: Option<Vec<Projection>> = match &plan {
        SqlPlan::Scan { projection, .. } => Some(projection.clone()),
        _ => None,
    };
    let pre_order_by_collection: Option<String> = match &plan {
        SqlPlan::Scan { collection, .. } => Some(collection.clone()),
        _ => None,
    };
    // A grouped SELECT list that holds a scalar subquery plans a tail over
    // the groups. The tail holds the ORDER BY, DISTINCT and the SELECT list.
    let grouped = has_aggregation(select, functions);
    let grouped_scalars = grouped
        && (holds_select_list_scalar(&select.projection)
            || crate::planner::having::has_having_subqueries(select));
    if let Some(order_by) = query_order_by
        && !grouped_scalars
    {
        plan = apply_order_by(&plan, order_by, functions, &select.projection, &scope)?;
    }
    check_distinct_order_by(select, query_order_by, &scope)?;
    // DISTINCT over groups reads the sorted group rows, and LIMIT then cuts
    // the rows it keeps.
    let grouped_distinct =
        grouped && !grouped_scalars && !matches!(select_distinct(select)?, SelectDistinct::None);
    if grouped_distinct {
        plan = distinct_over_groups(
            plan,
            select_distinct(select)?,
            &select.projection,
            functions,
            &scope,
        )?;
    }
    // Fall back to a SELECT-projection scan for hybrid-search and
    // text-search triggers. The `SELECT id, rrf_score(...) AS score
    // FROM c WHERE ... LIMIT N` shape has no ORDER BY, so
    // `apply_order_by` cannot fire. The same applies to
    // `SELECT id, bm25_score(field, term) FROM c ORDER BY id` where
    // ORDER BY does not contain a search trigger.
    //
    // Also fires when the plan is already `TextSearch` (set by the
    // WHERE `text_match(...)` path) and the SELECT list additionally
    // contains `bm25_score(...)` — in that case each call joins the
    // plan as a score column the executor injects.
    //
    // `apply_order_by` may have wrapped a search plan in a
    // post-processing tail to carry the sort, so the upgrade inspects
    // the body and is re-wrapped in place — otherwise the score column
    // the SELECT list asked for would never be attached.
    let upgrade = {
        let leaf = match &plan {
            SqlPlan::Subquery { input, .. } => input.as_ref(),
            other => other,
        };
        match scope.single_table() {
            Some(table) if matches!(leaf, SqlPlan::Scan { .. } | SqlPlan::TextSearch(_)) => {
                try_hybrid_from_projection(leaf, &select.projection, functions, table)?
            }
            _ => None,
        }
    };
    if let Some(upgraded_leaf) = upgrade {
        plan = match plan {
            SqlPlan::Subquery {
                filters,
                projection,
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
                ..
            } => SqlPlan::Subquery {
                input: Box::new(upgraded_leaf),
                filters,
                projection,
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
            },
            _ => upgraded_leaf,
        };
    }
    refuse_leaf_over_statement_relation(&plan, catalog)?;
    if crate::planner::session_substitute::resolve_session_in_plan_mut(
        &mut plan,
        &catalog.session_context(),
        &catalog.crs_context(),
    ) {
        catalog.mark_session_dependent();
    }
    apply_vector_pk_prefilter(&mut plan, catalog)?;
    apply_vector_index_prefilter(&mut plan, catalog)?;
    apply_vector_payload(
        &mut plan,
        catalog,
        pre_order_by_projection.as_deref(),
        pre_order_by_collection.as_deref(),
    )?;
    let plan = apply_limit(plan, &tail)?;
    // A search plan evaluates no expression. Its computed items move to a
    // tail now that the search holds its own ORDER BY and LIMIT bound.
    let calls = extract_select_search_calls(&select.projection, &scope, functions);
    let plan = lift_search_computed_with_calls(plan, functions, &calls);
    // ORDER BY and LIMIT sit on the aggregate by now, so the wrap
    // only restates the output columns around it. A DISTINCT tail over the
    // groups restates them already, as does the tail over joined scalars.
    if grouped_distinct || grouped_scalars {
        return Ok(plan);
    }
    wrap_aggregate_cp_items(plan, &select.projection, grouped, functions, &scope)
}

fn select_default_vector_field(table: Option<&ResolvedTable>) -> Option<String> {
    let Some(table) = table else {
        return Some(String::new());
    };
    if let Some(vp) = &table.info.vector_primary {
        return Some(vp.vector_field.clone());
    }
    let mut cols = table
        .info
        .columns
        .iter()
        .filter(|c| matches!(c.data_type, SqlDataType::Vector(_)))
        .map(|c| c.name.as_str());
    match (cols.next(), cols.next()) {
        (None, _) => Some(String::new()),
        (Some(only), None) => Some(only.to_owned()),
        (Some(_), Some(_)) => None,
    }
}

fn extract_select_search_calls(
    items: &[ast::SelectItem],
    scope: &TableScope,
    functions: &FunctionRegistry,
) -> Vec<Option<SelectSearchCall>> {
    let table = scope.single_table();
    let default_vec = select_default_vector_field(table);
    items
        .iter()
        .map(|item| {
            let expr = match item {
                ast::SelectItem::UnnamedExpr(e)
                | ast::SelectItem::ExprWithAlias { expr: e, .. } => e,
                _ => return None,
            };
            extract_search_call_expr(expr, table, default_vec.as_deref(), functions)
        })
        .collect()
}

fn func_call_name(func: &ast::Function) -> String {
    func.name
        .0
        .iter()
        .map(|p| match p {
            ast::ObjectNamePart::Identifier(ident) => normalize_ident(ident),
            _ => String::new(),
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn func_list_args(func: &ast::Function) -> Option<&[ast::FunctionArg]> {
    match &func.args {
        ast::FunctionArguments::List(list) if list.duplicate_treatment.is_none() => {
            Some(&list.args)
        }
        _ => None,
    }
}

fn has_named_args(args: &[ast::FunctionArg]) -> bool {
    args.iter()
        .any(|a| !matches!(a, ast::FunctionArg::Unnamed(_)))
}

fn extract_search_call_expr(
    mut expr: &ast::Expr,
    table: Option<&ResolvedTable>,
    default_vector_field: Option<&str>,
    functions: &FunctionRegistry,
) -> Option<SelectSearchCall> {
    while let ast::Expr::Nested(inner) = expr {
        expr = inner;
    }
    let ast::Expr::Function(func) = expr else {
        return None;
    };
    let name = func_call_name(func);
    let raw_args = func_list_args(func)?;
    let args = extract_func_args(func).ok()?;
    match functions.search_trigger(&name) {
        SearchTrigger::VectorSearch => {
            let ann_options = parse_ann_options(raw_args).ok()?;
            let (field, query_arg) = match args.as_slice() {
                [ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_)] | [] => return None,
                [query] => (default_vector_field?.to_string(), query),
                [column, query, ..] => {
                    let field = match table {
                        Some(t) => resolve_table_column(column, t).ok().flatten()?,
                        None => extract_column_name(column).ok()?,
                    };
                    (field, query)
                }
            };
            Some(SelectSearchCall::Vector {
                field: field.clone(),
                query_vector: extract_float_array(query_arg).ok()?,
                metric: resolve_vector_search_metric(&name, &field, table),
                ann_options,
            })
        }
        SearchTrigger::MultiVectorSearch => {
            if has_named_args(raw_args) {
                return None;
            }
            let query_arg = match args.as_slice() {
                [query]
                | [
                    ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_),
                    query,
                ] => query,
                _ => return None,
            };
            Some(SelectSearchCall::MultiVector {
                query_vector: extract_float_array(query_arg).ok()?,
            })
        }
        SearchTrigger::SparseSearch => {
            if has_named_args(raw_args) || args.len() != 2 {
                return None;
            }
            let field = match table {
                Some(t) => resolve_table_column(&args[0], t).ok().flatten()?,
                None => extract_column_name(&args[0]).ok()?,
            };
            let lit = extract_string_literal(&args[1]).ok()?;
            let parsed = nodedb_types::SparseVector::parse_literal(&lit).ok()?;
            Some(SelectSearchCall::Sparse {
                field,
                query_entries: parsed.entries().to_vec(),
            })
        }
        SearchTrigger::TextSearch | SearchTrigger::TextMatch => {
            let call = resolve_text_call(&name, func, table?).ok()?;
            Some(SelectSearchCall::Text {
                field: call.field,
                query: call.query,
                mode: call.options.params.mode,
                fuzzy: call.options.params.fuzzy,
            })
        }
        SearchTrigger::HybridSearch => {
            if has_named_args(raw_args) {
                return None;
            }
            extract_hybrid_call(&args, table?, functions)
        }
        _ => None,
    }
}

fn extract_hybrid_call(
    args: &[ast::Expr],
    table: &ResolvedTable,
    functions: &FunctionRegistry,
) -> Option<SelectSearchCall> {
    if args.len() < 2 {
        return None;
    }
    let ast::Expr::Function(vf) = &args[0] else {
        return None;
    };
    if functions.search_trigger(&func_call_name(vf)) != SearchTrigger::VectorSearch {
        return None;
    }
    let v_raw = func_list_args(vf)?;
    if has_named_args(v_raw) {
        return None;
    }
    let v_args = extract_func_args(vf).ok()?;
    let [v_col, v_query] = v_args.as_slice() else {
        return None;
    };
    let vector_field = resolve_table_column(v_col, table).ok().flatten()?;
    let query_vector = extract_float_array(v_query).ok()?;

    let ast::Expr::Function(tf) = &args[1] else {
        return None;
    };
    let t_name = func_call_name(tf);
    if functions.search_trigger(&t_name) != SearchTrigger::TextSearch {
        return None;
    }
    let text = resolve_text_call(&t_name, tf, table).ok()?;

    let base = HybridBaseCall {
        vector_field,
        query_vector,
        text_field: text.field,
        query_text: text.query,
        mode: text.options.params.mode,
        fuzzy: text.options.params.fuzzy,
    };
    if matches!(args.get(2), Some(ast::Expr::Function(_))) {
        if args.len() != 3 && args.len() != 6 {
            return None;
        }
        let ast::Expr::Function(gf) = &args[2] else {
            return None;
        };
        if functions.search_trigger(&func_call_name(gf)) != SearchTrigger::GraphSearch {
            return None;
        }
        let (seed, depth, label) = extract_graph_call_args(gf)?;
        let rrf_k = (rrf_k_at(args, 3)?, rrf_k_at(args, 4)?, rrf_k_at(args, 5)?);
        Some(SelectSearchCall::Hybrid(
            base,
            HybridMode::Triple {
                graph_seed_id: seed,
                graph_depth: depth,
                graph_edge_label: label,
                rrf_k,
            },
        ))
    } else if args.len() <= 4 {
        let (k1, k2) = (rrf_k_at(args, 2)?, rrf_k_at(args, 3)?);
        Some(SelectSearchCall::Hybrid(
            base,
            HybridMode::Two { rrf_k: (k1, k2) },
        ))
    } else {
        None
    }
}

fn rrf_k_at(args: &[ast::Expr], index: usize) -> Option<f64> {
    match args.get(index) {
        None => Some(60.0),
        Some(expr) => extract_float(expr)
            .ok()
            .filter(|k| k.is_finite() && *k > 0.0),
    }
}

fn extract_graph_call_args(func: &ast::Function) -> Option<(String, usize, Option<String>)> {
    let raw = func_list_args(func)?;
    let (mut pos, mut depth, mut label) = (Vec::new(), None, None);
    for arg in raw {
        let (key, val, op) = match arg {
            ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) if pos.len() < 2 => {
                pos.push(e);
                continue;
            }
            ast::FunctionArg::Named {
                name,
                arg,
                operator,
            } => (name.value.to_ascii_lowercase(), arg, operator),
            ast::FunctionArg::ExprNamed {
                name: ast::Expr::Identifier(id),
                arg,
                operator,
            } => (id.value.to_ascii_lowercase(), arg, operator),
            _ => return None,
        };
        let (true, ast::FunctionArgExpr::Expr(v)) = (*op == FunctionArgOperator::RightArrow, val)
        else {
            return None;
        };
        match key.as_str() {
            "depth" if depth.is_none() => {
                let ast::Expr::Value(val) = v else {
                    return None;
                };
                let ast::Value::Number(n, _) = &val.value else {
                    return None;
                };
                depth = Some(n.parse::<usize>().ok().filter(|&n| n > 0)?);
            }
            "label" if label.is_none() => label = Some(extract_string_literal(v).ok()?),
            _ => return None,
        }
    }
    let [_, seed] = pos.as_slice() else {
        return None;
    };
    Some((
        extract_string_literal(seed).ok()?,
        depth.unwrap_or(1),
        label,
    ))
}

#[cfg(test)]
mod tests {
    use super::super::fixtures::{plan_select_sql, try_plan_select_sql};
    use crate::error::SqlError;
    use crate::types::*;
    use nodedb_types::text_search::{QueryMode, TextColumnFault, TextSearchParams};
    #[test]
    fn order_by_vector_distance_with_array_join_fuses_into_vector_search() {
        let plan = plan_select_sql(
            "SELECT v.id FROM embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 10",
        );

        let SqlPlan::VectorSearch {
            collection,
            top_k,
            array_prefilter,
            ..
        } = plan
        else {
            panic!("expected fused VectorSearch plan");
        };
        assert_eq!(collection, "embeddings");
        assert_eq!(top_k, Some(10));
        let prefilter = array_prefilter.expect("array_prefilter must be set on fused plan");
        assert_eq!(prefilter.array_name, "genome");
        assert_eq!(prefilter.slice.dim_ranges.len(), 2);
    }

    #[test]
    fn fused_vector_array_join_preserves_collection_where_filters_unqualified() {
        let plan = plan_select_sql(
            "SELECT v.id FROM embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             WHERE v.category = 'keep' \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 10",
        );
        let SqlPlan::VectorSearch {
            collection,
            filters,
            array_prefilter,
            top_k,
            ..
        } = plan
        else {
            panic!("expected fused VectorSearch plan");
        };
        assert_eq!(collection, "embeddings");
        assert_eq!(top_k, Some(10));
        assert!(array_prefilter.is_some());
        assert_eq!(filters.len(), 1, "WHERE filter on v must be preserved");
        assert!(
            matches!(
                &filters[0].expr,
                FilterExpr::Expr(SqlExpr::BinaryOp { left, op: BinaryOp::Eq, right })
                    if matches!(left.as_ref(), SqlExpr::Column { table: None, name } if name == "category")
                    && matches!(right.as_ref(), SqlExpr::Literal(SqlValue::String(s)) if s == "keep")
            ),
            "column must be unqualified on single-collection VectorSearch: {filters:?}"
        );

        // Also exercises secondary-index prefilter extraction when an indexed equality rides on WHERE.
        let indexed = plan_select_sql(
            "SELECT v.id FROM tagged_embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             WHERE v.tag = 'a' \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 5",
        );
        let SqlPlan::VectorSearch {
            filters,
            array_prefilter,
            index_prefilter,
            ..
        } = indexed
        else {
            panic!("expected fused VectorSearch plan");
        };
        assert!(array_prefilter.is_some());
        assert_eq!(filters.len(), 1);
        assert_eq!(
            index_prefilter,
            Some(IndexPrefilter {
                field: "$.tag".into(),
                value: SqlValue::String("a".into()),
            })
        );
    }

    #[test]
    fn vector_array_join_with_array_side_filter_or_non_inner_declines_fusion() {
        for sql in [
            "SELECT v.id FROM embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             WHERE s.qual > 0.5 \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 10",
            "SELECT v.id FROM embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             WHERE v.category = 'keep' AND s.qual > 0.5 \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 10",
            "SELECT v.id FROM embeddings v \
             LEFT JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 10",
            "SELECT v.id FROM embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual AND s.qual > 0.5 \
             ORDER BY vector_distance(v.embedding, [1.0, 0.0, 0.0]) \
             LIMIT 10",
        ] {
            let plan = plan_select_sql(sql);
            assert!(
                matches!(&plan, SqlPlan::Subquery { input, .. } if matches!(input.as_ref(), SqlPlan::Join { .. })),
                "{sql}: expected fallback Join under Subquery, got {plan:?}"
            );
        }
    }

    #[test]
    fn sparse_score_with_array_slice_join_declines_fusion() {
        let plan = plan_select_sql(
            "SELECT v.id FROM embeddings v \
             JOIN ARRAY_SLICE('genome', '{chrom: [1, 1], pos: [0, 50000]}') AS s \
               ON v.id = s.qual \
             ORDER BY sparse_score(v.terms, '{3: 1.0, 7: 0.5}') DESC \
             LIMIT 5",
        );
        assert!(
            matches!(&plan, SqlPlan::Subquery { input, .. } if matches!(input.as_ref(), SqlPlan::Join { .. })),
            "SparseSearch must not fuse Join+ARRAY_SLICE and drop array_prefilter: {plan:?}"
        );
        let err = crate::planner::search_scope::refuse_row_scoped_search_functions(
            &plan,
            &crate::functions::registry::FunctionRegistry::new(),
        )
        .unwrap_err();
        assert!(
            matches!(err, SqlError::SearchFunctionOutsideSearch { ref name } if name == "sparse_score"),
            "expected SearchFunctionOutsideSearch, got {err:?}"
        );
    }

    #[test]
    fn vector_distance_two_args_produces_default_ann_options() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { ann_options, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(ann_options, VectorAnnOptions::default());
    }

    #[test]
    fn order_by_sparse_score_desc_routes_to_sparse_search() {
        // `ORDER BY sparse_score(field, '{dim: weight, ...}') DESC LIMIT k` must
        // route to `SqlPlan::SparseSearch` exactly as `vector_distance(...)` routes
        // to `SqlPlan::VectorSearch`. The query literal is parsed into sorted
        // `(dimension, weight)` entries and `top_k` tracks the LIMIT.
        let plan = plan_select_sql(
            "SELECT id FROM embeddings \
             ORDER BY sparse_score(terms, '{3: 1.0, 7: 0.5}') DESC LIMIT 5",
        );
        let SqlPlan::SparseSearch {
            collection,
            field,
            query_entries,
            top_k,
            ..
        } = plan
        else {
            panic!("expected SparseSearch plan");
        };
        assert_eq!(collection, "embeddings");
        assert_eq!(field, "terms");
        assert_eq!(top_k, Some(5));
        assert_eq!(query_entries, vec![(3, 1.0), (7, 0.5)]);
    }

    #[test]
    fn vector_distance_named_args_parses_ann_options() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [1.0, 0.0], quantization => 'rabitq', oversample => 3) LIMIT 5",
        );
        let SqlPlan::VectorSearch {
            ann_options,
            ef_search,
            top_k,
            ..
        } = plan
        else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(ann_options.quantization, Some(VectorQuantization::RaBitQ));
        assert_eq!(ann_options.oversample, Some(3));
        // ef_search falls back to top_k * 2 (no ef_search_override supplied).
        assert_eq!(ef_search, top_k.unwrap() * 2);
    }

    #[test]
    fn vector_distance_ef_search_override_applied() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [1.0], ef_search => 150) LIMIT 5",
        );
        let SqlPlan::VectorSearch { ef_search, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(ef_search, 150);
    }

    #[test]
    fn arrow_distance_operator_defers_metric_when_unconfigured() {
        // When collection metadata carries no configured index metric,
        // vector_distance defers to the runtime index metric (`None`).
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [1.0, 0.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { metric, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(metric, None);
    }

    #[test]
    fn a_lone_column_argument_matches_no_vector_distance_signature() {
        let err = try_plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding) LIMIT 5",
        )
        .unwrap_err();
        assert_eq!(
            err,
            SqlError::UndefinedFunction {
                name: "vector_distance".into()
            }
        );
        // The one-argument query-vector form still plans a search.
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(ARRAY[1.0, 0.0]) LIMIT 5",
        );
        assert!(matches!(plan, SqlPlan::VectorSearch { .. }));
    }

    #[test]
    fn cosine_distance_operator_yields_cosine_metric() {
        // The <=> operator rewrites to vector_cosine_distance(...).
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_cosine_distance(embedding, [1.0, 0.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { metric, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(metric, Some(DistanceMetric::Cosine));
    }

    #[test]
    fn neg_inner_product_operator_yields_inner_product_metric() {
        // The <#> operator rewrites to vector_neg_inner_product(...).
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_neg_inner_product(embedding, [1.0, 0.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { metric, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(metric, Some(DistanceMetric::InnerProduct));
    }

    #[test]
    fn vector_distance_function_defers_metric_when_unconfigured() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [1.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { metric, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(metric, None);
    }

    #[test]
    fn vector_cosine_distance_function_yields_cosine_metric() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_cosine_distance(embedding, [1.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { metric, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(metric, Some(DistanceMetric::Cosine));
    }

    #[test]
    fn vector_neg_inner_product_function_yields_inner_product_metric() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_neg_inner_product(embedding, [1.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { metric, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(metric, Some(DistanceMetric::InnerProduct));
    }

    /// The text plan of `plan`, under at most one post-processing tail.
    fn text_plan(plan: &SqlPlan) -> &TextSearchPlan {
        match plan {
            SqlPlan::TextSearch(search) => search,
            SqlPlan::Subquery { input, .. } => match input.as_ref() {
                SqlPlan::TextSearch(search) => search,
                other => panic!("expected TextSearch under the tail, got {other:?}"),
            },
            other => panic!("expected TextSearch, got {other:?}"),
        }
    }

    /// The field and top-k of a `Match` shape.
    fn match_shape(search: &TextSearchPlan) -> (Option<&str>, Option<usize>) {
        match &search.shape {
            TextSearchShape::Match { field, top_k, .. } => (field.as_deref(), *top_k),
            TextSearchShape::ScoreScan => panic!("expected a Match shape"),
        }
    }

    #[test]
    fn where_text_match_scopes_to_the_column_and_returns_every_match() {
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(title, 'rust')");
        let search = text_plan(&plan);
        assert_eq!(match_shape(search), (Some("title"), None));
        assert!(search.scores.is_empty());
        assert!(search.filters.is_empty());
    }

    #[test]
    fn where_text_match_star_reads_the_whole_document() {
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(*, 'rust')");
        assert_eq!(match_shape(text_plan(&plan)), (None, None));
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(docs.*, 'rust')");
        assert_eq!(match_shape(text_plan(&plan)), (None, None));
    }

    #[test]
    fn where_text_match_limit_is_the_top_k() {
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(body, 'rust') LIMIT 3");
        assert_eq!(match_shape(text_plan(&plan)), (Some("body"), Some(3)));
    }

    #[test]
    fn a_score_beside_a_match_keeps_the_match_shape() {
        let plan = plan_select_sql(
            "SELECT id, bm25_score(title, 'x') AS s FROM docs WHERE text_match(body, 'y')",
        );
        let search = text_plan(&plan);
        assert_eq!(match_shape(search), (Some("body"), None));
        assert_eq!(
            search.scores,
            vec![TextScoreColumn {
                field: Some("title".into()),
                query: "x".into(),
                mode: QueryMode::Or,
                fuzzy: false,
                alias: "s".into(),
            }]
        );
    }

    #[test]
    fn every_sibling_predicate_restricts_the_match() {
        let plan = plan_select_sql(
            "SELECT id FROM docs WHERE text_match(body, 'w') AND tag = 'a' AND n > 1 LIMIT 3",
        );
        let search = text_plan(&plan);
        assert_eq!(match_shape(search), (Some("body"), Some(3)));
        assert_eq!(search.filters.len(), 2);
    }

    #[test]
    fn a_score_without_a_match_scans_the_filtered_rows_in_order() {
        let plan = plan_select_sql(
            "SELECT id, bm25_score(body, 'x') FROM docs WHERE tag = 'a' ORDER BY id LIMIT 2",
        );
        let SqlPlan::Subquery {
            sort_keys, limit, ..
        } = &plan
        else {
            panic!("expected a post-processing tail, got {plan:?}");
        };
        assert_eq!(*limit, Some(2));
        assert_eq!(sort_keys.len(), 1);
        let search = text_plan(&plan);
        assert!(matches!(search.shape, TextSearchShape::ScoreScan));
        assert_eq!(search.filters.len(), 1);
        assert_eq!(search.scores.len(), 1);
        assert_eq!(search.scores[0].field.as_deref(), Some("body"));
    }

    #[test]
    fn order_by_score_sorts_by_the_score_column() {
        let plan =
            plan_select_sql("SELECT id FROM docs ORDER BY bm25_score(body, 'x') DESC LIMIT 5");
        let SqlPlan::Subquery {
            sort_keys, limit, ..
        } = &plan
        else {
            panic!("expected a post-processing tail, got {plan:?}");
        };
        assert_eq!(*limit, Some(5));
        let search = text_plan(&plan);
        assert!(matches!(search.shape, TextSearchShape::ScoreScan));
        let alias = &search.scores[0].alias;
        assert!(matches!(
            &sort_keys[0].expr,
            SqlExpr::Column { table: None, name } if name == alias
        ));
        assert!(!sort_keys[0].ascending);
        // A null score takes the default NULL placement of a DESC key: first.
        assert!(sort_keys[0].nulls_first);
    }

    #[test]
    fn order_by_score_honors_an_explicit_nulls_clause() {
        let plan = plan_select_sql(
            "SELECT id FROM docs ORDER BY bm25_score(body, 'x') DESC NULLS LAST LIMIT 5",
        );
        let SqlPlan::Subquery { sort_keys, .. } = &plan else {
            panic!("expected a post-processing tail, got {plan:?}");
        };
        assert!(!sort_keys[0].ascending);
        assert!(!sort_keys[0].nulls_first);

        let plan = plan_select_sql("SELECT id FROM docs ORDER BY bm25_score(body, 'x') LIMIT 5");
        let SqlPlan::Subquery { sort_keys, .. } = &plan else {
            panic!("expected a post-processing tail, got {plan:?}");
        };
        assert!(sort_keys[0].ascending);
        assert!(!sort_keys[0].nulls_first);
    }

    #[test]
    fn order_by_score_alias_reuses_the_select_alias() {
        let plan = plan_select_sql(
            "SELECT id, bm25_score(body, 'x') AS score FROM docs \
             WHERE text_match(body, 'x') ORDER BY score DESC LIMIT 20",
        );
        let search = text_plan(&plan);
        assert_eq!(match_shape(search), (Some("body"), None));
        assert_eq!(search.scores.len(), 1);
        assert_eq!(search.scores[0].alias, "score");
    }

    #[test]
    fn order_by_qualifier_of_the_table_names_its_column() {
        let plan = plan_select_sql("SELECT d.id FROM docs d ORDER BY bm25_score(d.body, 'x')");
        assert_eq!(text_plan(&plan).scores[0].field.as_deref(), Some("body"));
    }

    #[test]
    fn order_by_vector_qualifier_of_the_table_names_its_column() {
        let plan = plan_select_sql(
            "SELECT e.id FROM embeddings e ORDER BY vector_distance(e.embedding, [1.0, 0.0]) LIMIT 5",
        );
        let SqlPlan::VectorSearch { field, .. } = plan else {
            panic!("expected VectorSearch plan");
        };
        assert_eq!(field, "embedding");
    }

    #[test]
    fn order_by_foreign_qualifier_is_an_unknown_table() {
        let err = try_plan_select_sql("SELECT id FROM docs ORDER BY bm25_score(zz.body, 'x')")
            .unwrap_err();
        assert_eq!(err, SqlError::UnknownTable { name: "zz".into() });
    }

    #[test]
    fn a_literal_is_not_a_text_column() {
        let err =
            try_plan_select_sql("SELECT id FROM docs WHERE text_match('lit', 'x')").unwrap_err();
        assert!(matches!(
            err,
            SqlError::TextColumn {
                fault: TextColumnFault::NotAColumn,
                ..
            }
        ));
    }

    #[test]
    fn strict_columns_are_checked_for_text() {
        let plan = plan_select_sql("SELECT id FROM articles WHERE text_match(title, 'x')");
        assert_eq!(match_shape(text_plan(&plan)), (Some("title"), None));

        let err = try_plan_select_sql("SELECT id FROM articles WHERE text_match(views, 'x')")
            .unwrap_err();
        assert!(matches!(
            err,
            SqlError::TextColumn {
                fault: TextColumnFault::NotText { .. },
                ..
            }
        ));

        let err = try_plan_select_sql("SELECT id FROM articles WHERE text_match(ghost, 'x')")
            .unwrap_err();
        assert!(matches!(
            err,
            SqlError::TextColumn {
                ref collection,
                fault: TextColumnFault::Undeclared,
                ..
            } if collection == "articles"
        ));
    }

    /// The fault of planning `sql`, which must be a `TextColumn` error on
    /// `collection` and `column`.
    fn text_index_fault(sql: &str, collection: &str, column: &str) -> TextColumnFault {
        match try_plan_select_sql(sql) {
            Err(SqlError::TextColumn {
                collection: got_collection,
                column: got_column,
                fault,
                ..
            }) => {
                assert_eq!(got_collection, collection);
                assert_eq!(got_column, column);
                fault
            }
            other => panic!("expected a TextColumn error for {sql}, got {other:?}"),
        }
    }

    #[test]
    fn a_ready_indexed_field_plans_a_text_search() {
        let plan = plan_select_sql("SELECT id FROM notes WHERE text_match(body, 'x')");
        assert_eq!(match_shape(text_plan(&plan)), (Some("body"), None));
        plan_select_sql("SELECT id FROM notes WHERE text_match(*, 'x')");
        plan_select_sql("SELECT id, bm25_score(body, 'x') AS s FROM notes");
    }

    #[test]
    fn an_unindexed_field_refuses_every_text_read() {
        for sql in [
            "SELECT id FROM notes WHERE text_match(summary, 'x')",
            "SELECT id FROM notes WHERE text_match(summary, '\"a b\"')",
            "SELECT id FROM notes ORDER BY bm25_score(summary, 'x') DESC LIMIT 5",
            "SELECT id, bm25_score(summary, 'x') AS s FROM notes",
        ] {
            assert_eq!(
                text_index_fault(sql, "notes", "summary"),
                TextColumnFault::NotIndexed
            );
        }
    }

    #[test]
    fn the_whole_document_needs_a_ready_index() {
        assert_eq!(
            text_index_fault(
                "SELECT id FROM unindexed_notes WHERE text_match(*, 'x')",
                "unindexed_notes",
                nodedb_types::text_search::WHOLE_DOCUMENT,
            ),
            TextColumnFault::NotIndexed
        );
    }

    #[test]
    fn a_building_index_refuses_reads_as_still_building() {
        assert_eq!(
            text_index_fault(
                "SELECT id FROM notes WHERE text_match(title, 'x')",
                "notes",
                "title",
            ),
            TextColumnFault::IndexBuilding
        );
    }

    #[test]
    fn a_text_match_with_one_argument_is_an_arity_error() {
        let err = try_plan_select_sql("SELECT id FROM docs WHERE text_match(body)").unwrap_err();
        assert!(matches!(err, SqlError::Arity { .. }));
    }

    #[test]
    fn distinct_over_a_score_scan_is_refused() {
        let err =
            try_plan_select_sql("SELECT DISTINCT id, bm25_score(body, 'x') FROM docs").unwrap_err();
        assert!(matches!(err, SqlError::Unsupported { .. }));
    }

    #[test]
    fn aggregation_over_a_where_match_is_refused() {
        let err = try_plan_select_sql("SELECT count(*) FROM docs WHERE text_match(body, 'x')")
            .unwrap_err();
        assert!(matches!(err, SqlError::Unsupported { .. }));
    }

    #[test]
    fn hybrid_carries_both_columns_and_the_filters() {
        let plan = plan_select_sql(
            "SELECT id, rrf_score(vector_distance(emb, [1.0, 0.0]), bm25_score(title, 'rust')) \
             AS s FROM docs WHERE tag = 'a' LIMIT 5",
        );
        let SqlPlan::HybridSearch(hybrid) = plan else {
            panic!("expected HybridSearch, got {plan:?}");
        };
        assert_eq!(hybrid.vector_field, "emb");
        assert_eq!(hybrid.text_field.as_deref(), Some("title"));
        assert_eq!(hybrid.query_text, "rust");
        assert_eq!(hybrid.filters.len(), 1);
        assert_eq!(hybrid.top_k, 5);
    }

    #[test]
    fn a_prefix_token_in_a_scored_query_is_refused() {
        for sql in [
            "SELECT id, bm25_score(body, 'rust:*') AS s FROM docs",
            "SELECT id FROM docs ORDER BY bm25_score(body, 'lang rust:*') DESC LIMIT 5",
            "SELECT id, rrf_score(vector_distance(emb, [1.0, 0.0]), bm25_score(title, 'rust:*')) \
             AS s FROM docs LIMIT 5",
        ] {
            let err = try_plan_select_sql(sql).unwrap_err();
            assert!(
                matches!(err, SqlError::FeatureNotSupported { .. }),
                "{sql}: {err:?}"
            );
        }
    }

    /// The mode and fuzzy flag of a `Match` shape.
    fn match_options(search: &TextSearchPlan) -> (QueryMode, bool) {
        match &search.shape {
            TextSearchShape::Match { query, mode, .. } => (*mode, query.is_fuzzy()),
            TextSearchShape::ScoreScan => panic!("expected a Match shape"),
        }
    }

    /// The `Unsupported` detail of a planning error.
    fn unsupported_detail(sql: &str) -> String {
        match try_plan_select_sql(sql).unwrap_err() {
            SqlError::Unsupported { detail } => detail,
            other => panic!("expected Unsupported, got {other:?}"),
        }
    }

    #[test]
    fn text_match_without_options_runs_the_trait_default() {
        let defaults = TextSearchParams::default();
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(body, 'rust db')");
        assert_eq!(
            match_options(text_plan(&plan)),
            (defaults.mode, defaults.fuzzy)
        );
        let plan = plan_select_sql("SELECT id FROM docs ORDER BY bm25_score(body, 'x') LIMIT 5");
        let score = &text_plan(&plan).scores[0];
        assert_eq!((score.mode, score.fuzzy), (defaults.mode, defaults.fuzzy));
    }

    #[test]
    fn text_match_mode_option_reaches_the_plan() {
        let plan =
            plan_select_sql("SELECT id FROM docs WHERE text_match(body, 'rust db', mode => 'and')");
        assert_eq!(match_options(text_plan(&plan)), (QueryMode::And, false));
        let plan =
            plan_select_sql("SELECT id FROM docs WHERE text_match(body, 'rust db', mode => 'or')");
        assert_eq!(match_options(text_plan(&plan)), (QueryMode::Or, false));
    }

    #[test]
    fn text_match_fuzzy_option_reaches_the_plan() {
        let plan =
            plan_select_sql("SELECT id FROM docs WHERE text_match(body, 'databse', fuzzy => true)");
        assert_eq!(match_options(text_plan(&plan)), (QueryMode::Or, true));
        let plan = plan_select_sql(
            "SELECT id FROM docs WHERE text_match(body, 'databse', fuzzy => false, mode => 'and')",
        );
        assert_eq!(match_options(text_plan(&plan)), (QueryMode::And, false));
    }

    #[test]
    fn bm25_score_options_reach_the_score_column() {
        let plan = plan_select_sql(
            "SELECT id FROM docs \
             ORDER BY bm25_score(body, 'x y', mode => 'and', fuzzy => true) DESC LIMIT 5",
        );
        let score = &text_plan(&plan).scores[0];
        assert_eq!((score.mode, score.fuzzy), (QueryMode::And, true));
        let plan = plan_select_sql(
            "SELECT id, bm25_score(title, 'x', fuzzy => true) AS s FROM docs \
             WHERE text_match(body, 'y', mode => 'and')",
        );
        let search = text_plan(&plan);
        assert_eq!(match_options(search), (QueryMode::And, false));
        assert_eq!(
            (search.scores[0].mode, search.scores[0].fuzzy),
            (QueryMode::Or, true)
        );
    }

    #[test]
    fn hybrid_text_leg_takes_the_bm25_options() {
        let plan = plan_select_sql(
            "SELECT id, rrf_score(vector_distance(emb, [1.0, 0.0]), \
             bm25_score(title, 'rust', mode => 'and', fuzzy => true)) AS s FROM docs LIMIT 5",
        );
        let SqlPlan::HybridSearch(hybrid) = plan else {
            panic!("expected HybridSearch, got {plan:?}");
        };
        assert_eq!((hybrid.mode, hybrid.fuzzy), (QueryMode::And, true));
    }

    #[test]
    fn an_unknown_text_option_is_refused() {
        let detail =
            unsupported_detail("SELECT id FROM docs WHERE text_match(body, 'x', boost => 2)");
        assert!(
            detail.contains("unknown text-search option 'boost'"),
            "{detail}"
        );
        let detail = unsupported_detail(
            "SELECT id FROM docs ORDER BY bm25_score(body, 'x', slop => 1) LIMIT 5",
        );
        assert!(
            detail.contains("unknown text-search option 'slop'"),
            "{detail}"
        );
    }

    #[test]
    fn an_equals_text_option_is_refused() {
        let detail =
            unsupported_detail("SELECT id FROM docs WHERE text_match(body, 'x', mode = 'or')");
        assert!(detail.contains("use '=>'"), "{detail}");
    }

    #[test]
    fn a_positional_third_text_argument_is_refused() {
        let detail = unsupported_detail("SELECT id FROM docs WHERE text_match(body, 'x', 'fuzzy')");
        assert!(detail.contains("third positional argument"), "{detail}");
        let detail =
            unsupported_detail("SELECT id FROM docs WHERE text_match(body, 'x', { fuzzy: true })");
        assert!(detail.contains("third positional argument"), "{detail}");
    }

    #[test]
    fn options_on_a_phrase_query_are_refused() {
        let detail = unsupported_detail(
            "SELECT id FROM docs WHERE text_match(body, '\"quick fox\"', fuzzy => true)",
        );
        assert!(detail.contains("phrase"), "{detail}");
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(body, '\"quick fox\"')");
        assert!(matches!(
            &text_plan(&plan).shape,
            TextSearchShape::Match {
                query: crate::fts_types::FtsQuery::Phrase(_),
                ..
            }
        ));
    }

    #[test]
    fn text_match_trailing_prefix_operator_lowers_to_prefix_query() {
        let plan = plan_select_sql("SELECT id FROM docs WHERE text_match(body, 'rust:*')");
        assert!(matches!(
            &text_plan(&plan).shape,
            TextSearchShape::Match {
                query: crate::fts_types::FtsQuery::Prefix(p),
                ..
            } if p == "rust"
        ));
    }

    #[test]
    fn hybrid_without_a_vector_leg_is_an_error() {
        let err = try_plan_select_sql(
            "SELECT id, rrf_score(1, bm25_score(title, 'rust')) AS s FROM docs LIMIT 5",
        )
        .unwrap_err();
        assert!(matches!(err, SqlError::InvalidFunction { .. }));
    }

    const RRF: &str = "rrf_score(vector_distance(emb, [1.0, 0.0]), bm25_score(title, 'rust'))";

    /// The hybrid plan of `plan`, under at most one post-processing tail.
    fn hybrid_plan(plan: &SqlPlan) -> &HybridSearchPlan {
        match plan {
            SqlPlan::HybridSearch(hybrid) => hybrid,
            SqlPlan::Subquery { input, .. } => match input.as_ref() {
                SqlPlan::HybridSearch(hybrid) => hybrid,
                other => panic!("expected HybridSearch under the tail, got {other:?}"),
            },
            other => panic!("expected HybridSearch, got {other:?}"),
        }
    }

    /// The `InvalidFunction` detail of a planning error.
    fn invalid_function_detail(sql: &str) -> String {
        match try_plan_select_sql(sql).unwrap_err() {
            SqlError::InvalidFunction { detail } => detail,
            other => panic!("expected InvalidFunction for {sql}, got {other:?}"),
        }
    }

    #[test]
    fn a_projected_hybrid_sorted_by_another_column_ranks_limit_plus_offset_rows() {
        let plan = plan_select_sql(&format!(
            "SELECT id, {RRF} AS s FROM docs ORDER BY id LIMIT 30 OFFSET 4"
        ));
        let SqlPlan::Subquery {
            sort_keys,
            limit,
            offset,
            ..
        } = &plan
        else {
            panic!("expected a post-processing tail, got {plan:?}");
        };
        assert_eq!((*limit, *offset, sort_keys.len()), (Some(30), 4, 1));
        assert_eq!(hybrid_plan(&plan).top_k, 34);
    }

    #[test]
    fn a_hybrid_ranked_by_its_score_ranks_limit_plus_offset_rows() {
        let plan = plan_select_sql(&format!(
            "SELECT id, {RRF} AS s FROM docs ORDER BY s DESC LIMIT 5 OFFSET 2"
        ));
        assert_eq!(hybrid_plan(&plan).top_k, 7);
        let plan = plan_select_sql(&format!(
            "SELECT id, {RRF} AS s FROM docs ORDER BY s DESC LIMIT 25"
        ));
        assert!(matches!(plan, SqlPlan::HybridSearch(_)), "{plan:?}");
        assert_eq!(hybrid_plan(&plan).top_k, 25);
    }

    #[test]
    fn hybrid_order_by_score_asc_wraps_in_post_process_sort() {
        let plan = plan_select_sql(&format!(
            "SELECT id, title, {RRF} AS score FROM docs ORDER BY score ASC LIMIT 5"
        ));
        let SqlPlan::Subquery {
            input,
            projection,
            sort_keys,
            limit,
            offset,
            ..
        } = &plan
        else {
            panic!("expected Subquery post-process tail, got {plan:?}");
        };
        assert!(matches!(input.as_ref(), SqlPlan::HybridSearch(h) if h.top_k == 5));
        assert!(projection.is_empty());
        assert_eq!((*limit, *offset), (Some(5), 0));
        assert_eq!(sort_keys.len(), 1);
        assert!(matches!(
            &sort_keys[0].expr,
            SqlExpr::Column { table: None, name } if name == "score"
        ));
        assert!(sort_keys[0].ascending);
        assert!(!sort_keys[0].nulls_first);
    }

    #[test]
    fn hybrid_order_by_score_with_secondary_key_wraps_in_post_process_sort() {
        let plan = plan_select_sql(&format!(
            "SELECT title, {RRF} AS score FROM docs ORDER BY score DESC, id ASC LIMIT 5"
        ));
        let SqlPlan::Subquery {
            input,
            projection,
            sort_keys,
            limit,
            ..
        } = &plan
        else {
            panic!("expected Subquery post-process tail, got {plan:?}");
        };
        assert!(matches!(input.as_ref(), SqlPlan::HybridSearch(h) if h.top_k == 5));
        assert!(
            projection.is_empty(),
            "hybrid tail must inherit body projection rather than re-evaluating rrf_score"
        );
        assert_eq!(*limit, Some(5));
        assert_eq!(sort_keys.len(), 2);
        assert!(matches!(
            &sort_keys[0].expr,
            SqlExpr::Column { table: None, name } if name == "score"
        ));
        assert!(!sort_keys[0].ascending);
        assert!(matches!(
            &sort_keys[1].expr,
            SqlExpr::Column { table: None, name } if name == "id"
        ));
        assert!(sort_keys[1].ascending);
    }

    #[test]
    fn hybrid_triple_order_by_score_asc_wraps_in_post_process_sort() {
        let triple = "rrf_score(\
            vector_distance(emb, [1.0, 0.0]), \
            bm25_score(title, 'rust'), \
            graph_score(id, 'n1', depth => 1))";
        let plan = plan_select_sql(&format!(
            "SELECT id, {triple} AS score FROM docs ORDER BY score ASC LIMIT 5"
        ));
        let SqlPlan::Subquery {
            input,
            sort_keys,
            limit,
            ..
        } = &plan
        else {
            panic!("expected Subquery post-process tail, got {plan:?}");
        };
        assert!(matches!(input.as_ref(), SqlPlan::HybridSearchTriple(h) if h.top_k == 5));
        assert_eq!(*limit, Some(5));
        assert_eq!(sort_keys.len(), 1);
        assert!(sort_keys[0].ascending);
    }

    #[test]
    fn a_hybrid_with_no_limit_is_an_error() {
        for sql in [
            format!("SELECT id, {RRF} AS s FROM docs"),
            format!("SELECT id, {RRF} AS s FROM docs ORDER BY id"),
            format!("SELECT id, {RRF} AS s FROM docs ORDER BY s DESC"),
            format!("SELECT id FROM docs ORDER BY {RRF} DESC"),
        ] {
            let detail = invalid_function_detail(&sql);
            assert!(detail.contains("LIMIT"), "{sql}: {detail}");
        }
    }

    #[test]
    fn a_malformed_rrf_constant_is_an_error() {
        let legs = "vector_distance(emb, [1.0, 0.0]), bm25_score(title, 'rust')";
        for k in ["'x'", "0", "-5", "title"] {
            let sql = format!("SELECT id, rrf_score({legs}, {k}) AS s FROM docs LIMIT 5");
            let detail = invalid_function_detail(&sql);
            assert!(detail.contains("k1"), "{sql}: {detail}");
            let sql = format!("SELECT id, rrf_score({legs}, 60, {k}) AS s FROM docs LIMIT 5");
            let detail = invalid_function_detail(&sql);
            assert!(detail.contains("k2"), "{sql}: {detail}");
        }
        let plan = plan_select_sql(&format!(
            "SELECT id, rrf_score({legs}, 30, 10) AS s FROM docs LIMIT 5"
        ));
        let hybrid = hybrid_plan(&plan);
        assert_eq!(hybrid.rrf_k, (30.0, 10.0));

        let small = plan_select_sql(&format!(
            "SELECT id, rrf_score({legs}, 1, 1) AS s FROM docs LIMIT 5"
        ));
        let large = plan_select_sql(&format!(
            "SELECT id, rrf_score({legs}, 1000, 1000) AS s FROM docs LIMIT 5"
        ));
        assert_eq!(hybrid_plan(&small).rrf_k, (1.0, 1.0));
        assert_eq!(hybrid_plan(&large).rrf_k, (1000.0, 1000.0));
    }

    #[test]
    fn a_text_leg_other_than_bm25_score_is_an_error() {
        for leg in ["text_match(title, 'rust')", "upper(title)", "title"] {
            let sql = format!(
                "SELECT id, rrf_score(vector_distance(emb, [1.0, 0.0]), {leg}) AS s \
                 FROM docs LIMIT 5"
            );
            let detail = invalid_function_detail(&sql);
            assert!(detail.contains("bm25_score"), "{sql}: {detail}");
        }
    }

    /// The vector search's filter and top-k bound, from a top-level plan.
    fn vector_filters_and_k(plan: &SqlPlan) -> (usize, Option<usize>) {
        let SqlPlan::VectorSearch { filters, top_k, .. } = plan else {
            panic!("expected VectorSearch, got {plan:?}");
        };
        (filters.len(), *top_k)
    }

    /// The remote client's `vector_search(k, filter)` shape: the distance
    /// under its own row key needs no tail, so the search stays the root
    /// and keeps its filter and top-k bound.
    #[test]
    fn a_filtered_vector_search_without_computed_items_stays_whole() {
        for select in [
            "SELECT id",
            "SELECT id, vector_distance(embedding, ARRAY[0.0, 0.0]) AS distance",
        ] {
            let plan = plan_select_sql(&format!(
                "{select} FROM embeddings WHERE category = 'keep' \
                 ORDER BY vector_distance(embedding, ARRAY[0.0, 0.0]) LIMIT 2"
            ));
            assert_eq!(vector_filters_and_k(&plan), (1, Some(2)), "{select}");
        }
    }

    /// A WHERE predicate beside a sparse search rides on the search, so the
    /// search can filter before its top-k cut.
    #[test]
    fn a_where_predicate_with_a_sparse_search_rides_on_the_search() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings WHERE category = 'keep' \
             ORDER BY sparse_score(terms, '{3: 1.0}') DESC LIMIT 2",
        );
        let SqlPlan::SparseSearch { filters, top_k, .. } = &plan else {
            panic!("expected SparseSearch, got {plan:?}");
        };
        assert_eq!((filters.len(), *top_k), (1, Some(2)));

        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY sparse_score(terms, '{3: 1.0}') DESC LIMIT 2",
        );
        let SqlPlan::SparseSearch { filters, .. } = &plan else {
            panic!("expected SparseSearch, got {plan:?}");
        };
        assert!(filters.is_empty());
    }

    /// A computed item moves to a tail. The search below it keeps its filter
    /// and top-k bound, and the tail reads the distance by its row key.
    #[test]
    fn a_filtered_vector_search_with_a_computed_item_keeps_filter_and_k() {
        let plan = plan_select_sql(
            "SELECT id, upper(category) AS c, \
                    vector_distance(embedding, ARRAY[0.0, 0.0]) AS d \
             FROM embeddings WHERE category = 'keep' \
             ORDER BY vector_distance(embedding, ARRAY[0.0, 0.0]) LIMIT 2",
        );
        let SqlPlan::Subquery {
            input,
            projection,
            limit,
            ..
        } = &plan
        else {
            panic!("expected a tail, got {plan:?}");
        };
        assert_eq!(*limit, None, "the bound stays on the search");
        assert_eq!(vector_filters_and_k(input), (1, Some(2)));
        assert!(
            projection.iter().any(|p| matches!(
                p,
                Projection::Computed {
                    expr: SqlExpr::Column { name, .. },
                    alias,
                } if name == "distance" && alias == "d"
            )),
            "the tail reads the distance by its row key: {projection:?}"
        );
    }

    #[test]
    fn non_equivalent_select_search_calls_compute_independently_instead_of_reusing_order_by_score()
    {
        for (label, select_call, order_call) in [
            (
                "different_query_vector",
                "vector_distance(embedding, ARRAY[0.0, 1.0])",
                "vector_distance(embedding, ARRAY[1.0, 0.0])",
            ),
            (
                "different_metric",
                "vector_cosine_distance(embedding, ARRAY[1.0, 0.0])",
                "vector_distance(embedding, ARRAY[1.0, 0.0])",
            ),
            (
                "different_ann_options",
                "vector_distance(embedding, ARRAY[1.0, 0.0], ef_search => 50)",
                "vector_distance(embedding, ARRAY[1.0, 0.0], ef_search => 100)",
            ),
        ] {
            let sql = format!(
                "SELECT id, {select_call} AS d FROM embeddings ORDER BY {order_call} LIMIT 5"
            );
            let plan = plan_select_sql(&sql);
            let SqlPlan::Subquery {
                input, projection, ..
            } = plan
            else {
                panic!("{label}: expected Subquery tail, got {plan:?}");
            };
            assert!(
                matches!(input.as_ref(), SqlPlan::VectorSearch { .. }),
                "{label}: expected VectorSearch body"
            );
            let has_computed_fn = projection.iter().any(|p| {
                matches!(
                    p,
                    Projection::Computed {
                        expr: SqlExpr::Function { .. },
                        alias,
                    } if alias == "d"
                )
            });
            assert!(
                has_computed_fn,
                "{label}: expected non-equivalent SELECT call to evaluate in tail, got {projection:?}"
            );
        }

        // Different BM25 options in SELECT vs ORDER BY must not collide onto one
        // alias: TextSearch computes both scores separately, and ORDER BY sorts
        // on its own score column while SELECT returns `s`.
        let text_plan = plan_select_sql(
            "SELECT id, bm25_score(body, 'x', mode => 'and') AS s \
             FROM docs ORDER BY bm25_score(body, 'x', mode => 'or') DESC LIMIT 5",
        );
        let SqlPlan::Subquery {
            input,
            projection,
            sort_keys,
            limit,
            ..
        } = text_plan
        else {
            panic!("expected outer sort Subquery for non-equivalent bm25_score options");
        };
        assert_eq!(limit, Some(5));
        let SqlPlan::TextSearch(ts) = input.as_ref() else {
            panic!("expected TextSearch body carrying both score columns, got {input:?}");
        };
        assert_eq!(
            ts.scores.len(),
            2,
            "expected distinct SELECT and ORDER BY scores: {:?}",
            ts.scores
        );
        assert!(ts.scores.iter().any(|sc| {
            sc.alias == "s" && sc.mode == QueryMode::And && !sc.fuzzy && sc.query == "x"
        }));
        let order_score = ts
            .scores
            .iter()
            .find(|sc| sc.mode == QueryMode::Or && !sc.fuzzy && sc.query == "x")
            .expect("ORDER BY score column present");
        assert_ne!(order_score.alias, "s");
        assert!(matches!(
            &sort_keys[0].expr,
            SqlExpr::Column { table: None, name } if name == &order_score.alias
        ));
        assert!(projection.iter().any(|p| matches!(
            p,
            Projection::Computed {
                expr: SqlExpr::Column { table: None, name },
                alias,
            } if name == "s" && alias == "s"
        )));

        let sparse_plan = plan_select_sql(
            "SELECT id, sparse_score(terms, '{3: 1.0}') AS d \
             FROM embeddings ORDER BY sparse_score(terms, '{3: 2.0}') DESC LIMIT 5",
        );
        let SqlPlan::Subquery {
            input, projection, ..
        } = sparse_plan
        else {
            panic!("expected Subquery tail for non-equivalent sparse_score query");
        };
        assert!(matches!(input.as_ref(), SqlPlan::SparseSearch { .. }));
        assert!(
            projection.iter().any(|p| matches!(
                p,
                Projection::Computed {
                    expr: SqlExpr::Function { name, .. },
                    alias,
                } if name == "sparse_score" && alias == "d"
            )),
            "non-equivalent sparse call must compute independently: {projection:?}"
        );

        let hybrid_plan = plan_select_sql(
            "SELECT id, rrf_score(vector_distance(emb, ARRAY[1.0, 0.0]), bm25_score(title, 'rust'), 30, 10) AS s \
             FROM docs ORDER BY rrf_score(vector_distance(emb, ARRAY[1.0, 0.0]), bm25_score(title, 'rust'), 60, 60) DESC LIMIT 5",
        );
        let SqlPlan::Subquery {
            input, projection, ..
        } = hybrid_plan
        else {
            panic!("expected Subquery tail for non-equivalent rrf_score weights");
        };
        assert!(matches!(
            input.as_ref(),
            SqlPlan::HybridSearch(h) if h.score_alias.is_none()
        ));
        assert!(
            projection.iter().any(|p| matches!(
                p,
                Projection::Computed {
                    expr: SqlExpr::Function { name, .. },
                    alias,
                } if name == "rrf_score" && alias == "s"
            )),
            "non-equivalent hybrid weights must not bind to score key: {projection:?}"
        );
    }

    #[test]
    fn vector_and_sparse_limit_offset_fetch_limit_plus_offset_candidates() {
        let vec_plan = plan_select_sql(
            "SELECT id FROM embeddings \
             ORDER BY vector_distance(embedding, ARRAY[0.0, 0.0]) LIMIT 2 OFFSET 2",
        );
        let SqlPlan::Subquery {
            input,
            limit,
            offset,
            ..
        } = vec_plan
        else {
            panic!("expected Subquery tail for vector LIMIT+OFFSET");
        };
        assert_eq!(limit, Some(2));
        assert_eq!(offset, 2);
        let SqlPlan::VectorSearch {
            top_k, ef_search, ..
        } = *input
        else {
            panic!("expected VectorSearch under OFFSET tail");
        };
        assert_eq!(top_k, Some(4));
        assert_eq!(ef_search, 8);

        let zero_plan = plan_select_sql(
            "SELECT id FROM embeddings \
             ORDER BY vector_distance(embedding, ARRAY[0.0, 0.0]) LIMIT 0 OFFSET 2",
        );
        let SqlPlan::Subquery { input, limit, .. } = zero_plan else {
            panic!("expected Subquery tail for vector LIMIT 0 OFFSET 2");
        };
        assert_eq!(limit, Some(0));
        assert!(matches!(
            *input,
            SqlPlan::VectorSearch {
                top_k: Some(0),
                ef_search: 0,
                ..
            }
        ));

        let sparse_plan = plan_select_sql(
            "SELECT id FROM embeddings \
             ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 2 OFFSET 2",
        );
        let SqlPlan::Subquery {
            input,
            limit,
            offset,
            ..
        } = sparse_plan
        else {
            panic!("expected Subquery tail for sparse LIMIT+OFFSET");
        };
        assert_eq!(limit, Some(2));
        assert_eq!(offset, 2);
        assert!(matches!(
            *input,
            SqlPlan::SparseSearch { top_k: Some(4), .. }
        ));
    }

    #[test]
    fn sparse_score_strips_table_and_alias_qualifiers() {
        for sql in [
            "SELECT id FROM embeddings ORDER BY sparse_score(embeddings.terms, '{1: 1.0}') DESC LIMIT 3",
            "SELECT e.id FROM embeddings e ORDER BY sparse_score(e.terms, '{1: 1.0}') DESC LIMIT 3",
            "SELECT id, sparse_score(embeddings.terms, '{1: 1.0}') AS score FROM embeddings ORDER BY score DESC LIMIT 3",
        ] {
            let plan = plan_select_sql(sql);
            let field = match &plan {
                SqlPlan::SparseSearch { field, .. } => field,
                SqlPlan::Subquery { input, .. } => match input.as_ref() {
                    SqlPlan::SparseSearch { field, .. } => field,
                    other => panic!("{sql}: expected SparseSearch under Subquery, got {other:?}"),
                },
                other => panic!("{sql}: expected SparseSearch, got {other:?}"),
            };
            assert_eq!(field, "terms", "{sql}: qualifier must be stripped");
        }

        let err = try_plan_select_sql(
            "SELECT id FROM embeddings ORDER BY sparse_score(other.terms, '{1: 1.0}') DESC LIMIT 3",
        )
        .unwrap_err();
        assert!(
            matches!(err, SqlError::UnknownTable { ref name } if name == "other"),
            "expected UnknownTable for mismatched qualifier, got {err:?}"
        );
    }

    #[test]
    fn sparse_score_without_limit_is_unbounded() {
        let plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY sparse_score(terms, '{1: 1.0}') DESC",
        );
        assert!(
            matches!(plan, SqlPlan::SparseSearch { top_k: None, .. }),
            "expected unbounded SparseSearch, got {plan:?}"
        );

        let offset_plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY sparse_score(terms, '{1: 1.0}') DESC OFFSET 5",
        );
        match offset_plan {
            SqlPlan::Subquery {
                input,
                offset,
                limit,
                ..
            } => {
                assert_eq!(offset, 5);
                assert_eq!(limit, None);
                assert!(matches!(*input, SqlPlan::SparseSearch { top_k: None, .. }));
            }
            other => panic!("expected Subquery wrapping unbounded SparseSearch, got {other:?}"),
        }

        let zero_plan = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 0",
        );
        assert!(
            matches!(zero_plan, SqlPlan::SparseSearch { top_k: Some(0), .. }),
            "expected top_k: Some(0), got {zero_plan:?}"
        );
    }

    #[test]
    fn vector_distance_desc_and_sparse_score_asc_post_process_unbounded() {
        let vec_desc = plan_select_sql(
            "SELECT id FROM embeddings ORDER BY vector_distance(embedding, [0.0, 0.0]) DESC LIMIT 2",
        );
        match vec_desc {
            SqlPlan::Subquery {
                input,
                sort_keys,
                limit,
                ..
            } => {
                assert_eq!(limit, Some(2));
                assert_eq!(sort_keys.len(), 1);
                assert!(!sort_keys[0].ascending);
                assert!(matches!(
                    &sort_keys[0].expr,
                    SqlExpr::Column { table: None, name } if name == "distance"
                ));
                assert!(matches!(*input, SqlPlan::VectorSearch { top_k: None, .. }));
            }
            other => panic!("expected Subquery over unbounded VectorSearch, got {other:?}"),
        }

        let sparse_asc = plan_select_sql(
            "SELECT id, sparse_score(terms, '{1: 1.0}') AS sc FROM embeddings ORDER BY sc ASC LIMIT 2",
        );
        match sparse_asc {
            SqlPlan::Subquery {
                input,
                sort_keys,
                limit,
                ..
            } => {
                assert_eq!(limit, Some(2));
                assert_eq!(sort_keys.len(), 1);
                assert!(sort_keys[0].ascending);
                assert!(matches!(
                    &sort_keys[0].expr,
                    SqlExpr::Column { table: None, name } if name == "sc"
                ));
                // `lift_search_computed_with_calls` wraps a projected score alias
                // in an inner `Subquery` reading `"distance"` from `SparseSearch`.
                let leaf = match input.as_ref() {
                    SqlPlan::Subquery { input: inner, .. } => inner.as_ref(),
                    other => other,
                };
                assert!(
                    matches!(leaf, SqlPlan::SparseSearch { top_k: None, .. }),
                    "expected unbounded SparseSearch leaf, got {leaf:?}"
                );
            }
            other => panic!("expected Subquery over unbounded SparseSearch, got {other:?}"),
        }
    }

    #[test]
    fn distinct_with_vector_or_sparse_sort_is_refused_unless_subquery() {
        let sparse_err = try_plan_select_sql(
            "SELECT DISTINCT category FROM embeddings ORDER BY sparse_score(terms, '{1: 1.0}') DESC",
        )
        .unwrap_err();
        assert!(
            matches!(sparse_err, SqlError::Unsupported { ref detail } if detail.contains("DISTINCT")),
            "expected Unsupported mentioning DISTINCT, got {sparse_err:?}"
        );

        let vec_err = try_plan_select_sql(
            "SELECT DISTINCT category FROM embeddings ORDER BY vector_distance(embedding, [0.0, 0.0]) LIMIT 2",
        )
        .unwrap_err();
        assert!(
            matches!(vec_err, SqlError::Unsupported { ref detail } if detail.contains("DISTINCT")),
            "expected Unsupported mentioning DISTINCT, got {vec_err:?}"
        );

        let sub = try_plan_select_sql(
            "SELECT DISTINCT category FROM (SELECT category FROM embeddings ORDER BY sparse_score(terms, '{1: 1.0}') DESC LIMIT 5) sub",
        );
        assert!(sub.is_ok(), "subquery workaround must plan: {sub:?}");
    }
}
