// SPDX-License-Identifier: Apache-2.0

//! The SELECT list of a LATERAL subquery.
//!
//! The inner SELECT list names the columns the lateral relation exposes, so
//! `x.*` lists those columns and no other. Every LATERAL executor reads the
//! stored inner fields and evaluates no inner expression. A plain or renamed
//! column and a star are therefore the only entries an inner SELECT list
//! holds.

use crate::error::{Result, SqlError};
use crate::planner::select::convert_projection;
use crate::resolver::columns::TableScope;
use crate::types::{Projection, SqlExpr};

/// The inner SELECT list of `select`.
///
/// `inner_names` are the names the inner relation goes by inside the
/// subquery: its collection name and its alias. A column of the inner
/// relation is written unqualified, as the inner rows carry it. A column of
/// the outer relation keeps its qualifier. An evaluated entry is refused
/// with a typed error.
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
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
                Err(SqlError::Unsupported {
                    detail: format!(
                        "LATERAL subquery selects the expression '{alias}'. A LATERAL join \
                         reads stored columns and evaluates no expression of its inner \
                         SELECT list. Select the columns and compute '{alias}' in the outer \
                         SELECT list"
                    ),
                })
            }
        })
        .collect()
}
