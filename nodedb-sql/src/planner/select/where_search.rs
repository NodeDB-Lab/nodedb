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

use super::where_search_plans::{
    plan_multi_vector_from_where, plan_spatial_from_where, plan_text_from_where,
    plan_vector_from_where,
};
use crate::error::{Result, SqlError};
use crate::functions::registry::{FunctionRegistry, SearchTrigger};
use crate::parser::normalize::normalize_ident;
use crate::planner::ast_helpers::{flatten_and_expr, rebuild_and_expr};
use crate::types::*;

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
