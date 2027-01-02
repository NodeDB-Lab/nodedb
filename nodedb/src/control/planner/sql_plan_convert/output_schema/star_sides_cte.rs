// SPDX-License-Identifier: BUSL-1.1

//! Star-side collection through `SqlPlan::Cte` definitions and outer scans.

use nodedb_sql::SqlError;
use nodedb_sql::types::{CtePlan, Projection, SqlPlan};

use crate::control::server::response_shape::schema::OutputColumn;

use super::build::build_output_schema;
use super::columns::StarSide;
use super::cte_types::CteTypesCatalog;
use super::join_types::emits_right_rows;
use super::star_sides::{collect_star_sides, push_outer_sides};

/// Push the star sides of a `SqlPlan::Cte`'s outer query, resolving any scan
/// that names a definition in `definitions` to that definition body's ordered
/// output schema under the outer scan's alias. When `allow_open` is true, an
/// open body still pushes an open `StarSide` so closed sibling sides keep
/// their declared column order.
pub(super) fn collect_cte_star_sides(
    outer: &SqlPlan,
    definitions: &[(String, SqlPlan)],
    overlay: &CteTypesCatalog<'_>,
    database_id: nodedb_types::DatabaseId,
    allow_open: bool,
    out: &mut Vec<StarSide>,
) -> Result<bool, SqlError> {
    match outer {
        SqlPlan::Join {
            left,
            right,
            join_type,
            ..
        } => {
            let left_ok =
                collect_cte_star_sides(left, definitions, overlay, database_id, allow_open, out)?;
            if !left_ok {
                return Ok(false);
            }
            if !emits_right_rows(*join_type) {
                return Ok(true);
            }
            collect_cte_star_sides(right, definitions, overlay, database_id, allow_open, out)
        }
        SqlPlan::Scan {
            collection,
            alias,
            projection,
            ..
        } => {
            if let Some((_, body)) = definitions.iter().find(|(name, _)| name == collection) {
                let body_schema =
                    build_output_schema(std::slice::from_ref(body), overlay, database_id, None)?;
                let body_closed = !body_schema.columns.is_empty()
                    && (!body_schema.is_star || body_schema.star.expanded);
                let qualifier = alias.as_deref().unwrap_or(collection.as_str());
                if !body_closed {
                    if !allow_open {
                        return Ok(false);
                    }
                    let columns = body_schema
                        .columns
                        .into_iter()
                        .map(|col| OutputColumn {
                            lookup_key: cte_side_lookup_key(qualifier, &col),
                            ..col
                        })
                        .collect();
                    out.push(StarSide {
                        names: vec![qualifier.to_string()],
                        qualifier: Some(qualifier.to_string()),
                        unlisted_keys: true,
                        columns,
                        closed: false,
                    });
                    return Ok(true);
                }
                let keeps_all = projection.is_empty()
                    || projection
                        .iter()
                        .all(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
                let columns: Vec<OutputColumn> = if keeps_all {
                    body_schema
                        .columns
                        .into_iter()
                        .map(|col| OutputColumn {
                            lookup_key: cte_side_lookup_key(qualifier, &col),
                            ..col
                        })
                        .collect()
                } else {
                    let mut cols = Vec::new();
                    for p in projection {
                        let name = match p {
                            Projection::Column(q) => q.rsplit('.').next().unwrap_or(q.as_str()),
                            Projection::Computed { alias, .. }
                            | Projection::CpComputed { alias, .. } => alias.as_str(),
                            Projection::Star | Projection::QualifiedStar(_) => continue,
                        };
                        if let Some(col) =
                            body_schema.columns.iter().find(|c| c.display_name == name)
                        {
                            cols.push(OutputColumn {
                                lookup_key: cte_side_lookup_key(qualifier, col),
                                ..col.clone()
                            });
                        }
                    }
                    cols
                };
                out.push(StarSide {
                    names: vec![qualifier.to_string()],
                    qualifier: Some(qualifier.to_string()),
                    unlisted_keys: false,
                    columns,
                    closed: true,
                });
                return Ok(true);
            }
            if allow_open {
                push_outer_sides(outer, overlay, database_id, out)
            } else {
                collect_star_sides(outer, overlay, database_id, out)
            }
        }
        SqlPlan::Cte(CtePlan {
            definitions: inner_defs,
            outer: inner_outer,
        }) => {
            let inner_overlay = CteTypesCatalog::build(overlay, inner_defs, database_id)?;
            collect_cte_star_sides(
                inner_outer,
                inner_defs,
                &inner_overlay,
                database_id,
                allow_open,
                out,
            )
        }
        _ if allow_open => push_outer_sides(outer, overlay, database_id, out),
        _ => collect_star_sides(outer, overlay, database_id, out),
    }
}

/// Preserve internal duplicate-column keys (`\0{pos}:{name}`) when prefixing a
/// CTE/derived-table side's output column for an outer join star.
fn cte_side_lookup_key(qualifier: &str, col: &OutputColumn) -> String {
    let key = if col
        .lookup_key
        .starts_with(nodedb_query::expr::COMPUTED_KEY_MARK)
    {
        col.lookup_key.as_str()
    } else {
        col.display_name.as_str()
    };
    format!("{qualifier}.{key}")
}
