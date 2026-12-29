// SPDX-License-Identifier: Apache-2.0

//! Search-trigger detection in WHERE clauses.
//!
//! Recognises every `SearchTrigger` shape that has a docs-advertised WHERE
//! form: `TextMatch`, the spatial predicates, `VectorSearch`, and
//! `MultiVectorSearch`. The match on `SearchTrigger` is exhaustive so the
//! compiler refuses to forget a new trigger here when one is added.
//!
//! AND-recursion: when one side of an `AND` is a search trigger, the other
//! side is carried through as a scan filter — without this, the docs form
//! `WHERE tenant = 't1' AND embedding <-> $q` would silently drop the
//! tenant predicate after the vector trigger fires.

use std::ops::ControlFlow;

use nodedb_query::working_field::WORKING_FIELD_MARK;
use sqlparser::ast;

use super::entry_ann::parse_ann_options;
use super::fts_prefix::parse_prefix_fts_query;
use super::helpers::{
    convert_where_to_filters_with_catalog, extract_column_name, extract_float, extract_float_array,
    extract_func_args, resolve_vector_search_metric,
};
use super::text_call::{TextCall, resolve_text_call};
use crate::error::{Result, SqlError};
use crate::functions::registry::{FunctionRegistry, SearchTrigger};
use crate::parser::normalize::normalize_ident;
use crate::planner::ast_helpers::{flatten_and_expr, rebuild_and_expr};
use crate::planner::computed_tail;
use crate::types::*;

/// Default `top_k` placeholder used when a WHERE-derived search plan has no
/// surrounding `LIMIT`. `apply_limit` in `entry.rs` overwrites `top_k` and
/// `ef_search` from the user's `LIMIT N` after planning; this default only
/// survives when the query has no LIMIT, in which case the canonical pgvector
/// shape returns the 10 nearest rows.
const DEFAULT_TOP_K: usize = 10;

/// `2 * top_k` is the standard HNSW beam-width heuristic when the user has
/// not specified `ef_search` explicitly via `vector_distance(... ef_search => N)`.
const DEFAULT_EF_SEARCH_MULTIPLIER: usize = 2;

/// Try to detect search-triggering patterns in a WHERE clause.
pub(super) fn try_extract_where_search(
    expr: &ast::Expr,
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    let mut terms = Vec::new();
    flatten_and_expr(expr, &mut terms);
    let (joined, stored): (Vec<_>, Vec<_>) = terms.into_iter().partition(reads_working_field);
    // A search plan has no slot for a joined subquery value. A term that reads
    // one cannot be carried as a scan filter, so the search is refused by name.
    if !joined.is_empty() {
        if stored.is_empty() {
            return Ok(None);
        }
        let stored = rebuild_and_expr(stored);
        return match try_extract_with_extra_filters(
            &stored,
            table,
            catalog,
            functions,
            &[],
            projection,
        )? {
            Some(plan) => refuse_dropped_clauses(
                &plan,
                SearchBodyClauses {
                    has_subqueries: true,
                    aggregates: false,
                    distinct: false,
                    windows: false,
                },
            )
            .map(|()| None),
            None => Ok(None),
        };
    }
    try_extract_with_extra_filters(expr, table, catalog, functions, &[], projection)
}

/// Whether `expr` names a column the planner made, such as the joined value of
/// a scalar subquery.
fn reads_working_field(expr: &ast::Expr) -> bool {
    let marked = |ident: &ast::Ident| ident.value.contains(WORKING_FIELD_MARK);
    ast::visit_expressions(expr, |node| {
        let found = match node {
            ast::Expr::Identifier(ident) => marked(ident),
            ast::Expr::CompoundIdentifier(parts) => parts.iter().any(marked),
            _ => false,
        };
        if found {
            ControlFlow::Break(())
        } else {
            ControlFlow::Continue(())
        }
    })
    .is_break()
}

/// Internal entry that threads the sibling-AND predicates through to the
/// concrete trigger handler. The public entry calls this with none; each AND
/// recursion adds the *other* side of that AND, so a vector / spatial / text
/// trigger nested in `a AND (t AND b)` carries both `a` and `b` as scan
/// filters instead of silently dropping one.
fn try_extract_with_extra_filters(
    expr: &ast::Expr,
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    extra_filters: &[&ast::Expr],
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    match expr {
        ast::Expr::Function(func) => {
            let name = function_name(func);
            dispatch_trigger(
                &name,
                func,
                table,
                catalog,
                functions,
                extra_filters,
                projection,
            )
        }
        // AND: recurse on each side, carrying the other side as a scan filter.
        ast::Expr::BinaryOp {
            left,
            op: ast::BinaryOperator::And,
            right,
        } => {
            // Try left as the trigger, with right as a carried filter.
            let mut with_right = extra_filters.to_vec();
            with_right.push(right.as_ref());
            if let Some(plan) = try_extract_with_extra_filters(
                left,
                table,
                catalog,
                functions,
                &with_right,
                projection,
            )? {
                return Ok(Some(plan));
            }
            // Try right as the trigger, with left as a carried filter.
            let mut with_left = extra_filters.to_vec();
            with_left.push(left.as_ref());
            if let Some(plan) = try_extract_with_extra_filters(
                right, table, catalog, functions, &with_left, projection,
            )? {
                return Ok(Some(plan));
            }
            Ok(None)
        }
        // A parenthesised conjunction is the same conjunction.
        ast::Expr::Nested(inner) => try_extract_with_extra_filters(
            inner,
            table,
            catalog,
            functions,
            extra_filters,
            projection,
        ),
        _ => Ok(None),
    }
}

/// The SELECT clauses a WHERE-derived search plan has no slot for. The
/// statement's `AS OF` has a slot: the search reads at it.
pub(super) struct SearchBodyClauses {
    pub has_subqueries: bool,
    pub aggregates: bool,
    pub distinct: bool,
    pub windows: bool,
}

/// Refuse a WHERE-derived search plan whose SELECT carries a clause the plan
/// cannot hold. Returning the plan would answer the query without it.
pub(super) fn refuse_dropped_clauses(plan: &SqlPlan, clauses: SearchBodyClauses) -> Result<()> {
    let dropped = if clauses.has_subqueries {
        Some("a WHERE subquery")
    } else if clauses.aggregates {
        Some("aggregation")
    } else if clauses.distinct {
        Some("DISTINCT")
    } else if clauses.windows {
        Some("a window function")
    } else {
        None
    };
    match dropped {
        Some(clause) => Err(SqlError::Unsupported {
            detail: format!(
                "{clause} over a WHERE-clause {} is not supported; \
                 wrap the search in a subquery",
                plan.variant_name()
            ),
        }),
        None => Ok(()),
    }
}

fn function_name(func: &ast::Function) -> String {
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

fn dispatch_trigger(
    name: &str,
    func: &ast::Function,
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
    functions: &FunctionRegistry,
    extra_filters: &[&ast::Expr],
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    // Exhaustive match on `SearchTrigger`: when a new trigger is added,
    // this fails to compile until a WHERE-clause routing decision is made
    // for it. This is the structural fix for the original bug class —
    // silent fall-through on unhandled triggers.
    match functions.search_trigger(name) {
        SearchTrigger::TextMatch => {
            plan_text_from_where(name, func, table, catalog, extra_filters, projection)
        }
        SearchTrigger::SpatialDWithin
        | SearchTrigger::SpatialDWithin3D
        | SearchTrigger::SpatialContains
        | SearchTrigger::SpatialIntersects
        | SearchTrigger::SpatialWithin => {
            plan_spatial_from_where(name, func, table, catalog, extra_filters, projection)
        }
        SearchTrigger::VectorSearch => {
            plan_vector_from_where(name, func, table, catalog, extra_filters, projection)
        }
        SearchTrigger::MultiVectorSearch => {
            plan_multi_vector_from_where(func, table, extra_filters, projection)
        }
        // The remaining triggers either have no WHERE-clause shape advertised
        // anywhere in the docs (`HybridSearch`, `TextSearch`, the array TVFs,
        // `TimeBucket`) or are not search triggers at all (`None`). We fall
        // back to scalar evaluation, which matches the existing contract for
        // these surfaces. The match is exhaustive so a new trigger added to
        // the enum will fail this file at compile time, forcing a routing
        // decision rather than another silent fall-through.
        // `sparse_score(...)` is an ORDER BY similarity surface (canonical form
        // `ORDER BY sparse_score(field, '{...}') DESC LIMIT k`); it has no
        // WHERE-clause shape, so fall through to scalar evaluation like the
        // other non-WHERE search triggers.
        SearchTrigger::SparseSearch
        | SearchTrigger::HybridSearch
        | SearchTrigger::TextSearch
        | SearchTrigger::TimeBucket
        | SearchTrigger::ArraySlice
        | SearchTrigger::ArrayProject
        | SearchTrigger::ArrayAgg
        | SearchTrigger::ArrayElementwise
        | SearchTrigger::ArrayFlush
        | SearchTrigger::ArrayCompact
        // graph_score() is a planner-intercepted marker inside rrf_score(...);
        // it has no standalone WHERE-clause shape — fall through to scalar eval.
        | SearchTrigger::GraphSearch
        | SearchTrigger::None => Ok(None),
    }
}

/// The conjunction of every sibling-AND predicate, as scan filters.
fn extra_filter_to_filters(
    extra: &[&ast::Expr],
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
) -> Result<Vec<Filter>> {
    if extra.is_empty() {
        return Ok(Vec::new());
    }
    let scope = crate::resolver::columns::TableScope::single(table.clone())?;
    let mut filters = Vec::new();
    for e in extra {
        filters.extend(convert_where_to_filters_with_catalog(e, &scope, catalog)?);
    }
    Ok(filters)
}

fn plan_text_from_where(
    name: &str,
    func: &ast::Function,
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
    extra_filters: &[&ast::Expr],
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    use crate::fts_types::FtsQuery;

    let TextCall {
        field,
        query: query_text,
        options,
    } = resolve_text_call(name, func, table)?;
    let fuzzy = options.params.fuzzy;

    // Detect a phrase query: query_text surrounded by double-quotes.
    // SQL form: `text_match(body, '"quick brown fox"')`.
    // The outer SQL single-quotes are stripped by the SQL parser; the
    // inner double-quotes are literal characters in the string value.
    let fts_query =
        if query_text.starts_with('"') && query_text.ends_with('"') && query_text.len() > 2 {
            let inner = &query_text[1..query_text.len() - 1];
            let terms: Vec<String> = inner.split_whitespace().map(|s| s.to_string()).collect();
            if terms.len() > 1 {
                FtsQuery::Phrase(terms)
            } else {
                FtsQuery::Plain {
                    text: inner.to_string(),
                    fuzzy,
                }
            }
        } else if let Some(prefix_query) = parse_prefix_fts_query(&query_text, fuzzy) {
            prefix_query
        } else {
            FtsQuery::Plain {
                text: query_text,
                fuzzy,
            }
        };
    // A phrase matches its exact terms in order: neither option applies.
    if options.named && matches!(fts_query, FtsQuery::Phrase(_)) {
        return Err(SqlError::Unsupported {
            detail: format!(
                "{name}(): a phrase query matches its exact terms in order; \
                 the mode and fuzzy options do not apply to it"
            ),
        });
    }

    // `top_k: None` returns every match; `apply_limit` sets a LIMIT's bound.
    Ok(Some(SqlPlan::TextSearch(TextSearchPlan {
        collection: table.name.clone(),
        shape: TextSearchShape::Match {
            field,
            query: fts_query,
            mode: options.params.mode,
            top_k: None,
        },
        filters: extra_filter_to_filters(extra_filters, table, catalog)?,
        scores: Vec::new(),
        projection: projection.to_vec(),
        // The statement's `AS OF` is set where the search is planned.
        temporal: crate::temporal::TemporalScope::default(),
    })))
}

fn plan_vector_from_where(
    name: &str,
    func: &ast::Function,
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
    extra_filters: &[&ast::Expr],
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    let args = extract_func_args(func)?;
    if args.len() < 2 {
        return Ok(None);
    }
    let field = extract_column_name(&args[0])?;
    let query_vector = extract_float_array(&args[1])?;

    let raw_func_args: &[ast::FunctionArg] = match &func.args {
        ast::FunctionArguments::List(list) => &list.args,
        _ => &[],
    };
    let ann_options = parse_ann_options(raw_func_args)?;
    let ef_search = ann_options
        .ef_search_override
        .unwrap_or(DEFAULT_TOP_K * DEFAULT_EF_SEARCH_MULTIPLIER);

    let metric = resolve_vector_search_metric(name, &field, Some(table));
    Ok(Some(SqlPlan::VectorSearch {
        collection: table.name.clone(),
        field,
        query_vector,
        top_k: Some(DEFAULT_TOP_K),
        ef_search,
        metric,
        filters: extra_filter_to_filters(extra_filters, table, catalog)?,
        array_prefilter: None,
        index_prefilter: None,
        ann_options,
        // Vector-primary skip-payload-fetch and payload-filter peeling are
        // applied uniformly by the post-pass in `entry::plan_query` after
        // planning returns — see the `if let SqlPlan::VectorSearch ...`
        // block there. WHERE-derived plans flow through the same post-pass
        // and need no special handling here.
        skip_payload_fetch: false,
        payload_filters: Vec::new(),
        // Key conjuncts move here in the same post-pass.
        pk_prefilter: None,
        projection: projection.to_vec(),
        temporal: crate::temporal::TemporalScope::default(),
    }))
}

fn plan_multi_vector_from_where(
    func: &ast::Function,
    table: &crate::resolver::columns::ResolvedTable,
    extra_filters: &[&ast::Expr],
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    let args = extract_func_args(func)?;
    if args.len() < 2 {
        return Ok(None);
    }
    // multi_vector_distance(field, query_vector) — same shape as VectorSearch
    // but a separate plan variant. The sibling-AND filter would attach here
    // once the executor accepts filters on MultiVectorSearch; for now we keep
    // parity with the existing variant fields and raise on a sibling filter
    // so the user gets a clear "not yet supported here" instead of silent drop.
    if !extra_filters.is_empty() {
        return Err(SqlError::Unsupported {
            detail:
                "AND-combined predicates with multi_vector_distance(...) in WHERE are not supported; \
                 use a subquery or rewrite as ORDER BY"
                    .into(),
        });
    }
    let _field = extract_column_name(&args[0])?;
    let query_vector = extract_float_array(&args[1])?;
    Ok(Some(SqlPlan::MultiVectorSearch {
        collection: table.name.clone(),
        query_vector,
        top_k: DEFAULT_TOP_K,
        ef_search: DEFAULT_TOP_K * DEFAULT_EF_SEARCH_MULTIPLIER,
        projection: projection.to_vec(),
        temporal: crate::temporal::TemporalScope::default(),
    }))
}

fn plan_spatial_from_where(
    name: &str,
    func: &ast::Function,
    table: &crate::resolver::columns::ResolvedTable,
    catalog: &dyn SqlCatalog,
    extra_filters: &[&ast::Expr],
    projection: &[Projection],
) -> Result<Option<SqlPlan>> {
    let predicate = match name {
        "st_dwithin" => SpatialPredicate::DWithin,
        "st_3ddwithin" => SpatialPredicate::DWithin3D,
        "st_contains" => SpatialPredicate::Contains,
        "st_intersects" => SpatialPredicate::Intersects,
        "st_within" => SpatialPredicate::Within,
        _ => return Ok(None),
    };
    let args = extract_func_args(func)?;
    if args.is_empty() {
        return Err(SqlError::MissingField {
            field: "geometry column".into(),
            context: name.into(),
        });
    }
    if args.len() < 2 {
        return Err(SqlError::MissingField {
            field: "query geometry".into(),
            context: name.into(),
        });
    }
    let (field, geom_arg, predicate) =
        match (try_column_name(&args[0])?, try_column_name(&args[1])?) {
            (Some(col), None) => (col, &args[1], predicate),
            (None, Some(col)) => (col, &args[0], flip_asymmetric_spatial(predicate)),
            // Two columns or two non-column geometries have no single indexed column;
            // fall back to row-level scalar evaluation in WHERE.
            (Some(_), Some(_)) | (None, None) => return Ok(None),
        };
    let crs = catalog.crs_context();
    let geometry =
        crate::planner::geometry_expr::resolve_geometry_expr(geom_arg, &crs).map_err(|e| {
            SqlError::InvalidFunction {
                detail: format!("invalid geometry in {name}: {e}"),
            }
        })?;
    let issues = nodedb_spatial::validate::validate_geometry(geometry.geometry());
    if !issues.is_empty() {
        let reasons: Vec<String> = issues.iter().map(ToString::to_string).collect();
        return Err(SqlError::InvalidFunction {
            detail: format!("invalid geometry in {name}: {}", reasons.join("; ")),
        });
    }
    let distance = if args.len() >= 3 {
        extract_float(&args[2])?
    } else {
        0.0
    };
    let scan = SqlPlan::SpatialScan {
        collection: table.name.clone(),
        field,
        predicate,
        query_geometry: geometry,
        distance_meters: distance,
        attribute_filters: extra_filter_to_filters(extra_filters, table, catalog)?,
        // No LIMIT reads every matching row; an explicit LIMIT overwrites
        // this in `apply_limit`.
        limit: usize::MAX,
        projection: computed_tail::body_projection(projection),
        temporal: crate::temporal::TemporalScope::default(),
    };
    // The spatial scan evaluates no expression. A computed SELECT item runs
    // in a tail over the matched rows.
    Ok(Some(computed_tail::with_computed_tail(
        scan,
        projection,
        computed_tail::TailBounds::default(),
    )))
}

fn try_column_name(expr: &ast::Expr) -> Result<Option<String>> {
    match expr {
        ast::Expr::Identifier(_) | ast::Expr::CompoundIdentifier(_) => {
            extract_column_name(expr).map(Some)
        }
        _ => Ok(None),
    }
}

/// Swap `Contains` and `Within` when `args` pass `(query_geometry, col)`
/// instead of `(col, query_geometry)`: executor scans test `doc OP query`.
fn flip_asymmetric_spatial(predicate: SpatialPredicate) -> SpatialPredicate {
    match predicate {
        SpatialPredicate::Contains => SpatialPredicate::Within,
        SpatialPredicate::Within => SpatialPredicate::Contains,
        SpatialPredicate::DWithin | SpatialPredicate::DWithin3D | SpatialPredicate::Intersects => {
            predicate
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::SqlCatalogError;
    use crate::temporal::TemporalScope;
    use nodedb_types::DatabaseId;
    use sqlparser::ast::Statement;

    struct SpatialCatalog;

    impl SqlCatalog for SpatialCatalog {
        fn get_collection(
            &self,
            _: DatabaseId,
            name: &str,
        ) -> std::result::Result<Option<CollectionInfo>, SqlCatalogError> {
            Ok((name == "places").then(|| CollectionInfo {
                name: "places".into(),
                engine: EngineType::Spatial,
                columns: vec![ColumnInfo {
                    name: "loc".into(),
                    data_type: SqlDataType::Geometry,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                }],
                primary_key: Some("id".into()),
                has_auto_tier: false,
                indexes: Vec::new(),
                bitemporal: false,
                primary: nodedb_types::PrimaryEngine::Columnar,
                vector_primary: None,
                partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
                open_schema: CollectionInfo::open_schema_for(EngineType::Spatial),
                text_indexes: None,
                vector_indexes: None,
            }))
        }
    }

    fn plan(sql: &str) -> Result<SqlPlan> {
        let stmts = crate::parser::statement::parse_sql(sql).expect("parse sql");
        let Statement::Query(query) = &stmts[0] else {
            panic!("expected query");
        };
        crate::planner::select::plan_query(
            query,
            &SpatialCatalog,
            &FunctionRegistry::new(),
            TemporalScope::default(),
        )
    }

    #[test]
    fn geometry_first_spatial_predicates_flip_asymmetric_relations() {
        let poly = "'POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))'";
        match plan(&format!(
            "SELECT * FROM places WHERE ST_Contains({poly}, loc)"
        ))
        .unwrap()
        {
            SqlPlan::SpatialScan {
                field, predicate, ..
            } => {
                assert_eq!(field, "loc");
                assert_eq!(predicate, SpatialPredicate::Within);
            }
            other => panic!("expected SpatialScan, got {other:?}"),
        }

        match plan(&format!(
            "SELECT * FROM places WHERE ST_Within({poly}, loc)"
        ))
        .unwrap()
        {
            SqlPlan::SpatialScan {
                field, predicate, ..
            } => {
                assert_eq!(field, "loc");
                assert_eq!(predicate, SpatialPredicate::Contains);
            }
            other => panic!("expected SpatialScan, got {other:?}"),
        }

        match plan(&format!(
            "SELECT * FROM places WHERE ST_Intersects({poly}, loc)"
        ))
        .unwrap()
        {
            SqlPlan::SpatialScan {
                field, predicate, ..
            } => {
                assert_eq!(field, "loc");
                assert_eq!(predicate, SpatialPredicate::Intersects);
            }
            other => panic!("expected SpatialScan, got {other:?}"),
        }

        match plan("SELECT * FROM places WHERE ST_DWithin(ST_Point(1.0, 2.0), loc, 500)").unwrap() {
            SqlPlan::SpatialScan {
                field,
                predicate,
                distance_meters,
                ..
            } => {
                assert_eq!(field, "loc");
                assert_eq!(predicate, SpatialPredicate::DWithin);
                assert_eq!(distance_meters, 500.0);
            }
            other => panic!("expected SpatialScan, got {other:?}"),
        }
    }

    #[test]
    fn column_first_and_two_column_or_invalid_geometry_behave_correctly() {
        let poly = "'POLYGON((0 0, 10 0, 10 10, 0 10, 0 0))'";
        match plan(&format!(
            "SELECT * FROM places WHERE ST_Contains(loc, {poly})"
        ))
        .unwrap()
        {
            SqlPlan::SpatialScan { predicate, .. } => {
                assert_eq!(predicate, SpatialPredicate::Contains);
            }
            other => panic!("expected SpatialScan, got {other:?}"),
        }

        let two_cols = plan("SELECT * FROM places WHERE ST_Contains(loc, loc)").unwrap();
        assert!(matches!(two_cols, SqlPlan::Scan { .. }), "{two_cols:?}");

        let bad_geom = plan("SELECT * FROM places WHERE ST_Contains('NOT_WKT', loc)").unwrap_err();
        assert!(
            matches!(bad_geom, SqlError::InvalidFunction { .. }),
            "{bad_geom:?}"
        );
    }
}
