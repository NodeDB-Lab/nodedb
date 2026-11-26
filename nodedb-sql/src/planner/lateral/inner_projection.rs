// SPDX-License-Identifier: Apache-2.0

//! The SELECT list of a LATERAL subquery.
//!
//! The inner SELECT list names the columns the lateral relation exposes, so
//! `x.*` lists those columns and no other. A LATERAL join reads every stored
//! inner field. It evaluates each evaluated inner entry per inner row and
//! adds the value to that row under the entry's alias.

use crate::error::{Result, SqlError};
use crate::planner::select::convert_projection;
use crate::resolver::columns::TableScope;
use crate::types::{Projection, SqlExpr};

/// The inner SELECT list of `select`.
///
/// `inner_names` are the names the inner relation goes by inside the
/// subquery: its collection name and its alias. A column of the inner
/// relation is written unqualified, as the inner rows carry it. A column of
/// the outer relation keeps its qualifier, in a column entry and inside an
/// evaluated entry alike.
pub(super) fn inner_projection(
    select: &sqlparser::ast::Select,
    scope: &TableScope,
    inner_names: &[&str],
) -> Result<Vec<Projection>> {
    let converted = convert_projection(&select.projection, scope)?;
    // The qualifier a column keeps: `None` for the inner relation's own.
    let qualifier = |table: Option<&str>| {
        table
            .filter(|table| !inner_names.contains(table))
            .map(str::to_string)
    };
    converted
        .into_iter()
        .map(|item| match item {
            Projection::Column(qualified) => {
                let (table, name) = match qualified.rsplit_once('.') {
                    Some((table, name)) => (Some(table), name),
                    None => (None, qualified.as_str()),
                };
                Ok(Projection::Column(crate::planner::qualified_name(
                    qualifier(table).as_deref(),
                    name,
                )))
            }
            Projection::Computed {
                expr: SqlExpr::Column { table, name },
                alias,
            } => Ok(Projection::Computed {
                expr: SqlExpr::Column {
                    table: qualifier(table.as_deref()),
                    name,
                },
                alias,
            }),
            Projection::Star | Projection::QualifiedStar(_) => Ok(Projection::Star),
            Projection::Computed { mut expr, alias } => {
                unqualify_inner(&mut expr, &qualifier);
                Ok(Projection::Computed { expr, alias })
            }
            // A nested SELECT list never resolves a sequence accessor, so no
            // inner entry is evaluated on the Control Plane.
            Projection::CpComputed { alias, .. } => Err(SqlError::Unsupported {
                detail: format!(
                    "LATERAL subquery selects '{alias}', which the Control Plane evaluates; \
                     a LATERAL join evaluates its inner SELECT list per inner row"
                ),
            }),
        })
        .collect()
}

/// Rewrite each column of `expr` to the qualifier `qualifier` gives it:
/// none for the inner relation, its own for an outer relation.
fn unqualify_inner(expr: &mut SqlExpr, qualifier: &impl Fn(Option<&str>) -> Option<String>) {
    match expr {
        SqlExpr::Column { table, .. } => *table = qualifier(table.as_deref()),
        SqlExpr::Literal(_) | SqlExpr::Wildcard | SqlExpr::Subquery(_) => {}
        SqlExpr::BinaryOp { left, right, .. } => {
            unqualify_inner(left, qualifier);
            unqualify_inner(right, qualifier);
        }
        SqlExpr::UnaryOp { expr, .. }
        | SqlExpr::Cast { expr, .. }
        | SqlExpr::IsNull { expr, .. } => unqualify_inner(expr, qualifier),
        SqlExpr::Function { args, .. } | SqlExpr::ArrayLiteral(args) => {
            args.iter_mut()
                .for_each(|arg| unqualify_inner(arg, qualifier));
        }
        SqlExpr::Case {
            operand,
            when_then,
            else_expr,
        } => {
            if let Some(operand) = operand {
                unqualify_inner(operand, qualifier);
            }
            for (when, then) in when_then.iter_mut() {
                unqualify_inner(when, qualifier);
                unqualify_inner(then, qualifier);
            }
            if let Some(else_expr) = else_expr {
                unqualify_inner(else_expr, qualifier);
            }
        }
        SqlExpr::InList { expr, list, .. } => {
            unqualify_inner(expr, qualifier);
            list.iter_mut()
                .for_each(|item| unqualify_inner(item, qualifier));
        }
        SqlExpr::Between {
            expr, low, high, ..
        } => {
            unqualify_inner(expr, qualifier);
            unqualify_inner(low, qualifier);
            unqualify_inner(high, qualifier);
        }
        SqlExpr::Like { expr, pattern, .. } => {
            unqualify_inner(expr, qualifier);
            unqualify_inner(pattern, qualifier);
        }
    }
}

/// Whether an evaluated entry of `projection` reads an outer column. An
/// inner column is unqualified, so a qualified one names an outer relation.
pub(super) fn evaluated_reads_outer(projection: &[Projection]) -> bool {
    projection.iter().any(|entry| match entry {
        Projection::Computed { expr, .. } if !matches!(expr, SqlExpr::Column { .. }) => {
            crate::types::plan::referenced_columns(expr)
                .iter()
                .any(|column| column.contains('.'))
        }
        Projection::Computed { .. }
        | Projection::CpComputed { .. }
        | Projection::Column(_)
        | Projection::Star
        | Projection::QualifiedStar(_) => false,
    })
}

/// The expression of the evaluated entry `alias` names in `projection`.
pub(super) fn evaluated_alias<'a>(
    projection: &'a [Projection],
    alias: &str,
) -> Option<&'a SqlExpr> {
    projection.iter().find_map(|entry| match entry {
        Projection::Computed { expr, alias: own }
            if own == alias && !matches!(expr, SqlExpr::Column { .. }) =>
        {
            Some(expr)
        }
        Projection::Computed { .. }
        | Projection::CpComputed { .. }
        | Projection::Column(_)
        | Projection::Star
        | Projection::QualifiedStar(_) => None,
    })
}
