// SPDX-License-Identifier: Apache-2.0

//! Concrete WHERE-clause search plan builders (text, vector, multi-vector,
//! spatial) split out of `where_search.rs`.

use sqlparser::ast;

use super::entry_ann::parse_ann_options;
use super::fts_prefix::parse_prefix_fts_query;
use super::helpers::{
    convert_where_to_filters_with_catalog, extract_column_name, extract_float, extract_float_array,
    extract_func_args, resolve_vector_search_metric,
};
use super::text_call::{TextCall, resolve_text_call};
use crate::error::{Result, SqlError};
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

pub(super) fn plan_text_from_where(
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

pub(super) fn plan_vector_from_where(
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

pub(super) fn plan_multi_vector_from_where(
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

pub(super) fn plan_spatial_from_where(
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
