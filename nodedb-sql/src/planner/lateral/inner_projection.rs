// SPDX-License-Identifier: Apache-2.0

//! The SELECT list of a LATERAL subquery.
//!
//! The inner SELECT list names the columns the lateral relation exposes, so
//! `x.*` lists those columns and no other. A LATERAL join reads every stored
//! inner field. It evaluates each evaluated inner entry per inner row and
//! adds the value to that row under the entry's alias.

use nodedb_query::working_field::lateral_outer_column;

use super::outer_ref::marked_relation;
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
    // The qualifier a column keeps: `None` for the inner relation's own. A
    // column entry passes a merged-row field through, and the merged row
    // keys an outer field by its relation's own name.
    let qualifier = |table: Option<&str>| {
        table
            .filter(|table| !inner_names.contains(table))
            .map(|table| marked_relation(table).unwrap_or(table).to_string())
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
                unqualify_inner_columns(&mut expr, inner_names);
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

/// `expr` with each inner column unqualified and each outer column keeping
/// its qualifier. `inner_names` are the names the inner relation goes by.
pub(super) fn unqualify_inner_columns(expr: &mut SqlExpr, inner_names: &[&str]) {
    crate::planner::column_qualifiers::unqualify_columns(expr, inner_names);
}

/// Whether an evaluated entry of `projection` reads an outer column, which
/// its marked qualifier names.
pub(super) fn evaluated_reads_outer(projection: &[Projection]) -> bool {
    projection.iter().any(|entry| match entry {
        Projection::Computed { expr, .. } if !matches!(expr, SqlExpr::Column { .. }) => {
            crate::types::plan::referenced_columns(expr)
                .iter()
                .any(|column| lateral_outer_column(column).is_some())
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
