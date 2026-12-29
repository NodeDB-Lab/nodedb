// SPDX-License-Identifier: Apache-2.0

//! Relational tail for plans that cannot absorb ORDER BY / LIMIT / OFFSET.
//!
//! Most plan variants carry their own sort keys and row bound. The ones that
//! do not — search plans ranked by relevance, joins, lateral loops — used to
//! have the clause silently dropped, answering a bounded, ordered query with
//! unbounded rows in whatever order the engine produced. Wrapping them in
//! [`SqlPlan::Subquery`] routes the clause through the same
//! materialize-then-post-process node derived tables already use.
//!
//! A tail can only sort by a column the body still emits. A body that narrows
//! its rows to the SELECT list (`SELECT a.name … ORDER BY a.rank`) would drop
//! the sort column before the tail ever sees it, so the body is widened to
//! keep it and the tail carries the original projection to strip it again —
//! the tail projects *after* it sorts, so the narrowing costs nothing.

use crate::error::{Result, SqlError};
use crate::planner::qualified_name;
use crate::types::{
    DocumentIndexLookupPlan, LateralLoopPlan, LateralTopKPlan, RangeScanPlan, RecursiveScanPlan,
    TextSearchPlan, TimeseriesScanPlan,
};
use crate::types::{Projection, SortKey, SqlExpr, SqlPlan};

/// Wrap `input` in a post-processing node that applies `sort_keys`, `offset`
/// and `limit` over its materialized rows, in that order.
///
/// Filters are left empty so the body's own predicates pass through untouched.
/// The projection is empty unless the body had to be widened to keep a sort
/// column, in which case it is the body's original projection.
pub(in crate::planner::select) fn post_process(
    input: SqlPlan,
    sort_keys: Vec<SortKey>,
    limit: Option<usize>,
    offset: usize,
) -> Result<SqlPlan> {
    let mut input = input;
    let projection = retain_sort_columns(&mut input, &sort_keys)?;
    Ok(SqlPlan::Subquery {
        input: Box::new(input),
        filters: Vec::new(),
        projection,
        // The body keeps its own window specs; the tail evaluates none.
        window_functions: Vec::new(),
        sort_keys,
        offset,
        distinct: false,
        limit,
    })
}

/// Make every sort-key column survive `input`'s own projection.
///
/// Returns the projection the tail must apply: empty when the body already
/// emits every sort column (nothing was added, so nothing needs stripping),
/// otherwise the body's projection as it stood before widening.
///
/// A join or a LATERAL join emits merged rows, which carry every field of
/// every side. Under a computed sort key such a body keeps all of them, and
/// the tail sorts by the expression and then projects the SELECT list.
fn retain_sort_columns(input: &mut SqlPlan, sort_keys: &[SortKey]) -> Result<Vec<Projection>> {
    if sort_keys.is_empty() {
        return Ok(Vec::new());
    }
    let variant = input.variant_name();
    let merged_rows = matches!(
        input,
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)
    );

    let Some(projection) = body_projection_mut(input) else {
        // No SELECT-list projection to narrow rows with — every column the
        // body produces reaches the tail.
        return Ok(Vec::new());
    };
    // An empty or star projection keeps every column.
    if projection.is_empty()
        || projection
            .iter()
            .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)))
    {
        return Ok(Vec::new());
    }

    let original = projection.clone();
    let mut widened = false;
    for key in sort_keys {
        match &key.expr {
            SqlExpr::Column { table, name } => {
                if !projects_column(&original, table.as_deref(), name, merged_rows) {
                    projection.push(Projection::Column(qualified_name(table.as_deref(), name)));
                    widened = true;
                }
            }
            // Merged rows keep every field once the body drops its SELECT
            // list, and the tail evaluates the expression over them.
            // Return `original` directly — never `read_evaluated_values` —
            // because the body did not evaluate `original`.
            _ if merged_rows => {
                projection.clear();
                return Ok(original);
            }
            // Enumerate every column the computed sort expression reads and
            // widen the body projection so they survive into the tail.
            // Reject only if the expression contains an unenumerable subquery.
            expr => {
                let mut cols = Vec::new();
                if !collect_expr_columns(expr, &mut cols) {
                    return Err(SqlError::Unsupported {
                        detail: format!(
                            "ORDER BY over a computed expression on a {variant} plan whose \
                             projection narrows the row; project the sort expression's columns \
                             in the SELECT list"
                        ),
                    });
                }
                for (table, name) in cols {
                    if !projects_column(&original, table.as_deref(), name, merged_rows) {
                        let qualified = qualified_name(table.as_deref(), name);
                        if !projection.iter().any(|p| matches!(p, Projection::Column(c) if c.eq_ignore_ascii_case(&qualified))) {
                            projection.push(Projection::Column(qualified));
                        }
                        widened = true;
                    }
                }
            }
        }
    }

    Ok(if widened {
        read_evaluated_values(original)
    } else {
        Vec::new()
    })
}

/// `projection`, which a body below still evaluates, with each evaluated
/// entry reading the value the body wrote under its alias.
///
/// The body's rows hold each entry's value under `alias`, not the source
/// column name. So a tail that restates the list reads `alias` and never
/// evaluates the entry again. This applies to renamed columns
/// (`Projection::Computed { expr: SqlExpr::Column { .. }, alias }`) as well
/// as complex computed expressions. A Control-Plane entry evaluates after the
/// rows return.
pub(in crate::planner::select) fn read_evaluated_values(
    projection: Vec<Projection>,
) -> Vec<Projection> {
    projection
        .into_iter()
        .map(|entry| match entry {
            Projection::Column(_)
            | Projection::CpComputed { .. }
            | Projection::Star
            | Projection::QualifiedStar(_) => entry,
            Projection::Computed { alias, .. } => Projection::Computed {
                expr: SqlExpr::Column {
                    table: None,
                    name: alias.clone(),
                },
                alias,
            },
        })
        .collect()
}

/// Collect every `(table, name)` column reference inside `expr`.
///
/// Returns `false` if `expr` contains a nested `SqlExpr::Subquery`, whose
/// column references cannot be widened onto the outer body.
fn collect_expr_columns<'a>(
    expr: &'a SqlExpr,
    out: &mut Vec<(&'a Option<String>, &'a str)>,
) -> bool {
    match expr {
        SqlExpr::Column { table, name } => {
            out.push((table, name.as_str()));
            true
        }
        SqlExpr::Literal(_) | SqlExpr::Wildcard => true,
        SqlExpr::Subquery(_) => false,
        SqlExpr::BinaryOp { left, right, .. } | SqlExpr::QuantifiedCompare { left, right, .. } => {
            collect_expr_columns(left, out) && collect_expr_columns(right, out)
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => collect_expr_columns(expr, out),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            args.iter().all(|arg| collect_expr_columns(arg, out))
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            operand
                .as_deref()
                .is_none_or(|e| collect_expr_columns(e, out))
                && when_then
                    .iter()
                    .all(|(w, t)| collect_expr_columns(w, out) && collect_expr_columns(t, out))
                && else_expr
                    .as_deref()
                    .is_none_or(|e| collect_expr_columns(e, out))
        }
        SqlExpr::InList { expr, list, .. } => {
            collect_expr_columns(expr, out)
                && list.iter().all(|item| collect_expr_columns(item, out))
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            collect_expr_columns(expr, out)
                && collect_expr_columns(low, out)
                && collect_expr_columns(high, out)
        }
        SqlExpr::Like { expr, pattern, .. } => {
            collect_expr_columns(expr, out) && collect_expr_columns(pattern, out)
        }
    }
}

/// Whether `projection` already emits the column `table.name`, under either its
/// own name or a computed alias.
///
/// A qualified column is emitted only by an entry that reads it. An entry of
/// another relation can share its name: `SELECT x.name ... ORDER BY y.name`
/// projects no `y.name`, and neither does `x.id AS name`.
///
/// Over merged join rows (`merged_rows`) a qualified key reads the row key
/// `x.name`. A renamed entry writes its value under the alias alone, also when
/// the alias repeats the name: `SELECT x.name AS name ... ORDER BY x.name`.
fn projects_column(
    projection: &[Projection],
    table: Option<&str>,
    name: &str,
    merged_rows: bool,
) -> bool {
    let reads = |other: Option<&str>, column: &str| {
        column.eq_ignore_ascii_case(name)
            && match (other, table) {
                (Some(other), Some(table)) => other.eq_ignore_ascii_case(table),
                _ => true,
            }
    };
    projection.iter().any(|p| match p {
        Projection::Column(projected) => match projected.rsplit_once('.') {
            Some((other, column)) => reads(Some(other), column),
            None => reads(None, projected),
        },
        Projection::Computed { alias, expr } => {
            alias.eq_ignore_ascii_case(name)
                && (table.is_none()
                    || !merged_rows
                        && matches!(expr, SqlExpr::Column { table: other, name: column }
                        if reads(other.as_deref(), column)))
        }
        Projection::CpComputed { alias, .. } => table.is_none() && alias.eq_ignore_ascii_case(name),
        Projection::Star | Projection::QualifiedStar(_) => true,
    })
}

/// The SELECT-list projection a plan narrows its rows with, when it has one.
///
/// `None` means the variant emits whatever columns its source produced, so a
/// sort key cannot be projected away.
pub(super) fn body_projection_mut(plan: &mut SqlPlan) -> Option<&mut Vec<Projection>> {
    match plan {
        SqlPlan::Scan { projection, .. }
        | SqlPlan::Join { projection, .. }
        | SqlPlan::PointGet { projection, .. }
        | SqlPlan::RangeScan(RangeScanPlan { projection, .. })
        | SqlPlan::DocumentIndexLookup(DocumentIndexLookupPlan { projection, .. })
        | SqlPlan::TimeseriesScan(TimeseriesScanPlan { projection, .. })
        | SqlPlan::VectorSearch { projection, .. }
        | SqlPlan::MultiVectorSearch { projection, .. }
        | SqlPlan::SparseSearch { projection, .. }
        | SqlPlan::TextSearch(TextSearchPlan { projection, .. })
        | SqlPlan::SpatialScan { projection, .. }
        | SqlPlan::RecursiveScan(RecursiveScanPlan { projection, .. })
        | SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. })
        | SqlPlan::Subquery { projection, .. } => Some(projection),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::SqlValue;

    #[test]
    fn read_evaluated_values_rewrites_renamed_columns() {
        let proj = vec![
            Projection::Computed {
                expr: SqlExpr::Column {
                    table: Some("c".into()),
                    name: "id".into(),
                },
                alias: "a".into(),
            },
            Projection::Column("keep".into()),
        ];
        let rewritten = read_evaluated_values(proj);
        assert!(matches!(
            &rewritten[0],
            Projection::Computed {
                expr: SqlExpr::Column { table: None, name },
                alias,
            } if name == "a" && alias == "a"
        ));
        assert!(matches!(&rewritten[1], Projection::Column(c) if c == "keep"));
    }

    #[test]
    fn a_column_of_another_relation_does_not_stand_for_a_sort_column() {
        let column = |table: &str, name: &str| SqlExpr::Column {
            table: Some(table.into()),
            name: name.into(),
        };
        let renamed = |expr: SqlExpr| Projection::Computed {
            expr,
            alias: "k".into(),
        };
        let other = [Projection::Column("x.k".into())];
        assert!(!projects_column(&other, Some("y"), "k", false));
        assert!(projects_column(&other, Some("x"), "k", false));
        assert!(projects_column(&other, None, "k", false));
        assert!(!projects_column(
            &[renamed(column("x", "n"))],
            Some("y"),
            "k",
            false
        ));
        assert!(projects_column(
            &[renamed(column("y", "k"))],
            Some("y"),
            "k",
            false
        ));
        assert!(projects_column(
            &[renamed(column("x", "n"))],
            None,
            "k",
            false
        ));
        // A merged row holds the renamed value under `k`, not under `y.k`.
        let renamed_to_itself = [renamed(column("y", "k"))];
        assert!(!projects_column(&renamed_to_itself, Some("y"), "k", true));
        assert!(projects_column(&renamed_to_itself, None, "k", true));
        assert!(projects_column(&other, Some("x"), "k", true));
    }

    #[test]
    fn text_search_widens_for_computed_sort_expr() {
        let mut plan = SqlPlan::TextSearch(TextSearchPlan {
            collection: "d".into(),
            shape: crate::types::TextSearchShape::ScoreScan,
            filters: Vec::new(),
            scores: Vec::new(),
            projection: vec![Projection::Column("id".into())],
            temporal: crate::TemporalScope::default(),
        });
        let sort_keys = vec![SortKey {
            expr: SqlExpr::Function {
                name: "vector_distance".into(),
                args: vec![
                    SqlExpr::Column {
                        table: None,
                        name: "emb".into(),
                    },
                    SqlExpr::Literal(SqlValue::String("[0,1]".into())),
                ],
                distinct: false,
            },
            ascending: true,
            nulls_first: false,
        }];
        let tail_proj = retain_sort_columns(&mut plan, &sort_keys).expect("widened");
        let SqlPlan::TextSearch(TextSearchPlan { projection, .. }) = &plan else {
            panic!("expected TextSearch");
        };
        assert!(
            projection
                .iter()
                .any(|p| matches!(p, Projection::Column(c) if c == "emb"))
        );
        assert_eq!(tail_proj.len(), 1);
    }

    #[test]
    fn merged_join_path_b_returns_original_unrewritten() {
        let mut join = SqlPlan::Join {
            left: Box::new(SqlPlan::ConstantResult {
                columns: Vec::new(),
                values: Vec::new(),
                cast_types: Vec::new(),
                volatile: false,
            }),
            right: Box::new(SqlPlan::ConstantResult {
                columns: Vec::new(),
                values: Vec::new(),
                cast_types: Vec::new(),
                volatile: false,
            }),
            on: Vec::new(),
            join_type: crate::types::JoinType::Inner,
            condition: None,
            limit: None,
            projection: vec![Projection::Computed {
                expr: SqlExpr::Column {
                    table: Some("items".into()),
                    name: "id".into(),
                },
                alias: "x".into(),
            }],
            filters: Vec::new(),
        };
        let sort_keys = vec![SortKey {
            expr: SqlExpr::Function {
                name: "lower".into(),
                args: vec![SqlExpr::Column {
                    table: Some("items".into()),
                    name: "title".into(),
                }],
                distinct: false,
            },
            ascending: false,
            nulls_first: false,
        }];
        let tail_proj = retain_sort_columns(&mut join, &sort_keys).expect("path b");
        assert!(matches!(join, SqlPlan::Join { projection, .. } if projection.is_empty()));
        assert!(matches!(
            &tail_proj[0],
            Projection::Computed {
                expr: SqlExpr::Column { table: Some(t), name },
                alias,
            } if t == "items" && name == "id" && alias == "x"
        ));
    }
}
