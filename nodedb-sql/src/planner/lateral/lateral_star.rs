// SPDX-License-Identifier: Apache-2.0

//! A `lateral.*` over a LATERAL join's merged rows.
//!
//! A merged row carries every stored inner field, while the lateral relation
//! exposes only its inner SELECT list. A tail over the merged rows therefore
//! lists that SELECT list for `lateral.*`, so DISTINCT and the response read
//! the relation's columns and no other field.

use crate::types::{Projection, SqlExpr};

/// `projection` with each `lateral_alias.*` replaced by the columns of
/// `inner_list`, the inner SELECT list. A list with a star keeps every stored
/// field, so the star stays.
pub(super) fn expand_lateral_star(
    projection: Vec<Projection>,
    lateral_alias: &str,
    inner_list: &[Projection],
) -> Vec<Projection> {
    let keeps_every_field = inner_list.is_empty()
        || inner_list
            .iter()
            .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if keeps_every_field {
        return projection;
    }
    let mut out = Vec::with_capacity(projection.len() + inner_list.len());
    for entry in projection {
        match entry {
            Projection::QualifiedStar(qualifier) if qualifier == lateral_alias => {
                out.extend(
                    inner_list
                        .iter()
                        .filter_map(|inner| inner_column(inner, lateral_alias)),
                );
            }
            Projection::QualifiedStar(_)
            | Projection::Star
            | Projection::Column(_)
            | Projection::Computed { .. }
            | Projection::CpComputed { .. } => out.push(entry),
        }
    }
    out
}

/// The merged-row column one inner SELECT-list entry exposes.
fn inner_column(inner: &Projection, lateral_alias: &str) -> Option<Projection> {
    match inner {
        // An outer column keeps its own qualifier.
        Projection::Column(name) if name.contains('.') => Some(Projection::Column(name.clone())),
        Projection::Column(name) => Some(Projection::Column(format!("{lateral_alias}.{name}"))),
        Projection::Computed {
            expr: SqlExpr::Column { table, name },
            alias,
        } => Some(Projection::Computed {
            expr: SqlExpr::Column {
                table: Some(table.clone().unwrap_or_else(|| lateral_alias.to_string())),
                name: name.clone(),
            },
            alias: alias.clone(),
        }),
        // An evaluated entry joins the inner row under its alias.
        Projection::Computed { alias, .. } => {
            Some(Projection::Column(format!("{lateral_alias}.{alias}")))
        }
        // The planner refuses a Control-Plane inner entry, and a star keeps
        // the lateral star whole before this runs.
        Projection::CpComputed { .. } | Projection::Star | Projection::QualifiedStar(_) => None,
    }
}
