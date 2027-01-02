// SPDX-License-Identifier: Apache-2.0

//! Vector-search-on-join target detection.
//!
//! A `JOIN` shape `vector_collection ⋈ ARRAY_SLICE(...)` is fused into a
//! single `VectorSearch` plan whose surrogate-bitmap prefilter is sourced
//! from the array slice. This module isolates the AST inspection used by
//! the trigger detector to recognise the fusion-eligible join shape and
//! preserve pushable collection filters.

use crate::planner::join::array_arm::array_read;
use crate::temporal::TemporalScope;
use crate::types::{ArraySlicePlan, Filter, FilterExpr, JoinType, SqlExpr, SqlPlan};

/// Result of inspecting a `SqlPlan::Join` for the
/// `ORDER BY vector_distance(...) + JOIN ARRAY_SLICE(...)` fusion shape.
pub(super) struct VectorJoinTarget {
    /// Vector collection backing the search (left or right of the join).
    pub vector_collection: String,
    /// Array slice that materializes into a surrogate prefilter.
    pub array_prefilter: Option<crate::types::ArrayPrefilter>,
    /// Unqualified filters preserved from both the vector scan and the join.
    pub filters: Vec<Filter>,
}

/// Inspect `plan` (which must be `SqlPlan::Join`) for a fusion-eligible
/// `scan ⋈ ARRAY_SLICE(...)` shape.
///
/// Requires an `Inner` join with no residual `ON` condition, a plain vector
/// `Scan`, an uncapped/unbounded `ArraySlice`, and filters that target only the
/// vector collection (never the array slice or cross-side expressions). Returns
/// `None` otherwise so the caller falls through to non-fused join planning.
pub(super) fn extract_vector_join_target(plan: &SqlPlan) -> Option<VectorJoinTarget> {
    let SqlPlan::Join {
        left,
        right,
        join_type: JoinType::Inner,
        condition: None,
        filters: join_filters,
        ..
    } = plan
    else {
        return None;
    };

    let (collection, alias, scan_filters, slice) = match (array_read(left), array_read(right)) {
        (
            SqlPlan::Scan {
                collection,
                alias,
                filters: scan_filters,
                sort_keys,
                limit: None,
                offset: 0,
                distinct: false,
                window_functions,
                ..
            },
            SqlPlan::ArraySlice(slice),
        )
        | (
            SqlPlan::ArraySlice(slice),
            SqlPlan::Scan {
                collection,
                alias,
                filters: scan_filters,
                sort_keys,
                limit: None,
                offset: 0,
                distinct: false,
                window_functions,
                ..
            },
        ) if sort_keys.is_empty() && window_functions.is_empty() => {
            (collection, alias, scan_filters, slice)
        }
        _ => return None,
    };

    // The prefilter carries the array name and box only. A slice that a
    // zone, row cap or temporal scope also bounds plans as a plain join.
    let ArraySlicePlan {
        name,
        slice,
        limit,
        zone,
        temporal,
        ..
    } = slice;
    if zone.is_some() || limit.is_some() || *temporal != TemporalScope::default() {
        return None;
    }

    let scan_qualifier = alias.as_deref().unwrap_or(collection.as_str());
    let mut filters = Vec::with_capacity(scan_filters.len() + join_filters.len());
    for filter in scan_filters {
        filters.push(rewrite_filter_for_scan(filter, scan_qualifier, true)?);
    }
    for filter in join_filters {
        // Join-row filters qualify the vector scan by `scan_qualifier`, while
        // ArraySlice has no row qualifier (`table: None`). Reject any
        // unqualified or foreign-table filter so array predicates stay on Join.
        filters.push(rewrite_filter_for_scan(filter, scan_qualifier, false)?);
    }

    Some(VectorJoinTarget {
        vector_collection: collection.clone(),
        array_prefilter: Some(crate::types::ArrayPrefilter {
            array_name: name.clone(),
            slice: slice.clone(),
        }),
        filters,
    })
}

fn rewrite_field(field: &str, scan_qualifier: &str, allow_unqualified: bool) -> Option<String> {
    if let Some((qualifier, column)) = field.split_once('.') {
        qualifier
            .eq_ignore_ascii_case(scan_qualifier)
            .then(|| column.to_string())
    } else if allow_unqualified {
        Some(field.to_string())
    } else {
        None
    }
}

fn rewrite_filter_for_scan(
    filter: &Filter,
    scan_qualifier: &str,
    allow_unqualified: bool,
) -> Option<Filter> {
    let expr = match &filter.expr {
        FilterExpr::Comparison { field, op, value } => FilterExpr::Comparison {
            field: rewrite_field(field, scan_qualifier, allow_unqualified)?,
            op: *op,
            value: value.clone(),
        },
        FilterExpr::InList { field, values } => FilterExpr::InList {
            field: rewrite_field(field, scan_qualifier, allow_unqualified)?,
            values: values.clone(),
        },
        FilterExpr::Between { field, low, high } => FilterExpr::Between {
            field: rewrite_field(field, scan_qualifier, allow_unqualified)?,
            low: low.clone(),
            high: high.clone(),
        },
        FilterExpr::IsNull { field } => FilterExpr::IsNull {
            field: rewrite_field(field, scan_qualifier, allow_unqualified)?,
        },
        FilterExpr::IsNotNull { field } => FilterExpr::IsNotNull {
            field: rewrite_field(field, scan_qualifier, allow_unqualified)?,
        },
        FilterExpr::And(children) => FilterExpr::And(
            children
                .iter()
                .map(|c| rewrite_filter_for_scan(c, scan_qualifier, allow_unqualified))
                .collect::<Option<Vec<_>>>()?,
        ),
        FilterExpr::Or(children) => FilterExpr::Or(
            children
                .iter()
                .map(|c| rewrite_filter_for_scan(c, scan_qualifier, allow_unqualified))
                .collect::<Option<Vec<_>>>()?,
        ),
        FilterExpr::Not(child) => FilterExpr::Not(Box::new(rewrite_filter_for_scan(
            child,
            scan_qualifier,
            allow_unqualified,
        )?)),
        FilterExpr::Expr(expr) => FilterExpr::Expr(rewrite_expr_for_scan(
            expr,
            scan_qualifier,
            allow_unqualified,
        )?),
    };
    Some(Filter { expr })
}

fn rewrite_expr_for_scan(
    expr: &SqlExpr,
    scan_qualifier: &str,
    allow_unqualified: bool,
) -> Option<SqlExpr> {
    let rewrite = |e: &SqlExpr| rewrite_expr_for_scan(e, scan_qualifier, allow_unqualified);
    match expr {
        SqlExpr::Column { table, name } => match table.as_deref() {
            Some(qualifier) if qualifier.eq_ignore_ascii_case(scan_qualifier) => {
                Some(SqlExpr::Column {
                    table: None,
                    name: name.clone(),
                })
            }
            Some(_) => None,
            None if allow_unqualified => Some(SqlExpr::Column {
                table: None,
                name: name.clone(),
            }),
            None => None,
        },
        SqlExpr::Literal(_) => Some(expr.clone()),
        SqlExpr::Wildcard | SqlExpr::Subquery(_) => None,
        SqlExpr::BinaryOp { left, op, right } => Some(SqlExpr::BinaryOp {
            left: Box::new(rewrite(left)?),
            op: *op,
            right: Box::new(rewrite(right)?),
        }),
        SqlExpr::UnaryOp { op, expr } => Some(SqlExpr::UnaryOp {
            op: *op,
            expr: Box::new(rewrite(expr)?),
        }),
        SqlExpr::Function {
            name,
            args,
            distinct,
        } => Some(SqlExpr::Function {
            name: name.clone(),
            args: args.iter().map(rewrite).collect::<Option<Vec<_>>>()?,
            distinct: *distinct,
        }),
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => Some(SqlExpr::Case {
            operand: match operand {
                Some(e) => Some(Box::new(rewrite(e)?)),
                None => None,
            },
            when_then: when_then
                .iter()
                .map(|(w, t)| Ok::<_, ()>((rewrite(w).ok_or(())?, rewrite(t).ok_or(())?)))
                .collect::<std::result::Result<Vec<_>, _>>()
                .ok()?,
            else_expr: match else_expr {
                Some(e) => Some(Box::new(rewrite(e)?)),
                None => None,
            },
        }),
        SqlExpr::Cast { expr, to_type } => Some(SqlExpr::Cast {
            expr: Box::new(rewrite(expr)?),
            to_type: to_type.clone(),
        }),
        SqlExpr::IsNull { expr, negated } => Some(SqlExpr::IsNull {
            expr: Box::new(rewrite(expr)?),
            negated: *negated,
        }),
        SqlExpr::InList {
            expr,
            list,
            negated,
        } => Some(SqlExpr::InList {
            expr: Box::new(rewrite(expr)?),
            list: list.iter().map(rewrite).collect::<Option<Vec<_>>>()?,
            negated: *negated,
        }),
        SqlExpr::Between {
            expr,
            low,
            high,
            negated,
        } => Some(SqlExpr::Between {
            expr: Box::new(rewrite(expr)?),
            low: Box::new(rewrite(low)?),
            high: Box::new(rewrite(high)?),
            negated: *negated,
        }),
        SqlExpr::Like {
            expr,
            pattern,
            escape,
            negated,
            case_insensitive,
        } => Some(SqlExpr::Like {
            expr: Box::new(rewrite(expr)?),
            pattern: Box::new(rewrite(pattern)?),
            escape: escape.clone(),
            negated: *negated,
            case_insensitive: *case_insensitive,
        }),
        SqlExpr::ArrayLiteral(items) => Some(SqlExpr::ArrayLiteral(
            items.iter().map(rewrite).collect::<Option<Vec<_>>>()?,
        )),
        SqlExpr::QuantifiedCompare {
            left,
            op,
            all,
            right,
        } => Some(SqlExpr::QuantifiedCompare {
            left: Box::new(rewrite(left)?),
            op: *op,
            all: *all,
            right: Box::new(rewrite(right)?),
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::{CompareOp, EngineType, SqlValue};

    #[test]
    fn preserves_scan_filters_on_fused_vector_join() {
        let scan = SqlPlan::Scan {
            collection: "embeddings".into(),
            alias: Some("v".into()),
            engine: EngineType::DocumentSchemaless,
            filters: vec![Filter {
                expr: FilterExpr::Comparison {
                    field: "v.status".into(),
                    op: CompareOp::Eq,
                    value: SqlValue::String("active".into()),
                },
            }],
            projection: Vec::new(),
            sort_keys: Vec::new(),
            limit: None,
            offset: 0,
            distinct: false,
            window_functions: Vec::new(),
            temporal: TemporalScope::default(),
        };
        let slice = SqlPlan::ArraySlice(ArraySlicePlan {
            name: "genome".into(),
            slice: Default::default(),
            attr_projection: Vec::new(),
            limit: None,
            zone: None,
            temporal: TemporalScope::default(),
            physical: false,
        });
        let join = SqlPlan::Join {
            left: Box::new(scan),
            right: Box::new(slice),
            on: vec![("id".into(), "qual".into())],
            join_type: JoinType::Inner,
            condition: None,
            limit: Some(5),
            projection: Vec::new(),
            filters: vec![Filter {
                expr: FilterExpr::Comparison {
                    field: "v.tag".into(),
                    op: CompareOp::Eq,
                    value: SqlValue::String("a".into()),
                },
            }],
        };

        let target = extract_vector_join_target(&join).expect("fusion target");
        assert_eq!(target.vector_collection, "embeddings");
        assert_eq!(target.filters.len(), 2);
        assert!(matches!(
            &target.filters[0].expr,
            FilterExpr::Comparison { field, .. } if field == "status"
        ));
        assert!(matches!(
            &target.filters[1].expr,
            FilterExpr::Comparison { field, .. } if field == "tag"
        ));
    }

    #[test]
    fn a_zero_cap_slice_does_not_fuse() {
        let join = |limit: Option<u32>| SqlPlan::Join {
            left: Box::new(SqlPlan::Scan {
                collection: "embeddings".into(),
                alias: None,
                engine: EngineType::DocumentSchemaless,
                filters: Vec::new(),
                projection: Vec::new(),
                sort_keys: Vec::new(),
                limit: None,
                offset: 0,
                distinct: false,
                window_functions: Vec::new(),
                temporal: TemporalScope::default(),
            }),
            right: Box::new(SqlPlan::ArraySlice(ArraySlicePlan {
                name: "genome".into(),
                slice: Default::default(),
                attr_projection: Vec::new(),
                limit,
                zone: None,
                temporal: TemporalScope::default(),
                physical: false,
            })),
            on: vec![("id".into(), "qual".into())],
            join_type: JoinType::Inner,
            condition: None,
            limit: Some(5),
            projection: Vec::new(),
            filters: Vec::new(),
        };

        assert!(extract_vector_join_target(&join(None)).is_some());
        assert!(extract_vector_join_target(&join(Some(0))).is_none());
    }
}
