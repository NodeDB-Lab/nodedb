// SPDX-License-Identifier: BUSL-1.1

//! The columns and sort keys a subquery tail runs over.

use nodedb_physical::physical_plan::SortKeySpec;
use nodedb_sql::types::{Projection, SortKey, SqlExpr, WindowSpec};

/// A Control-Plane-computed item keeps the base columns its expression reads,
/// not its alias: the Control Plane evaluates it once the tail returns, then
/// drops those columns.
///
/// A `ProviderScan` runs the same tail over its materialized rows, so it
/// prunes its columns by this list too.
pub(super) fn lower_subquery_projection(
    projection: &[Projection],
    window_functions: &[WindowSpec],
    merged_doc_body: bool,
) -> crate::Result<Vec<String>> {
    let row_key = |name: &str| {
        if merged_doc_body {
            name.to_string()
        } else {
            name.rsplit('.').next().unwrap_or(name).to_string()
        }
    };
    let mut names = Vec::with_capacity(projection.len() + window_functions.len());
    for p in projection {
        match p {
            Projection::Column(qname) => names.push(row_key(qname)),
            Projection::QualifiedStar(qualifier) if merged_doc_body => {
                names.push(format!("{qualifier}.*"));
            }
            Projection::Star | Projection::QualifiedStar(_) => return Ok(Vec::new()),
            // The star of one side under its bare names. The computed entry
            // `side.* AS *` tells the tail to drop the qualifier.
            Projection::Computed {
                expr:
                    SqlExpr::Column {
                        table: Some(side),
                        name,
                    },
                alias,
            } if name == "*" && alias == "*" => names.push(format!("{side}.*")),
            // A renamed column no evaluation writes stays under its source key.
            Projection::Computed {
                expr: SqlExpr::Column { table, name },
                alias,
            } if super::aggregate::keeps_source_key(projection, alias, merged_doc_body) => {
                names.push(row_key(&nodedb_sql::planner::qualified_name(
                    table.as_deref(),
                    name,
                )));
            }
            Projection::Computed { alias, .. } => names.push(alias.clone()),
            Projection::CpComputed { expr, .. } => {
                for column in nodedb_sql::types::plan::referenced_columns(expr) {
                    let key = row_key(&column);
                    if !names.contains(&key) {
                        names.push(key);
                    }
                }
            }
        }
    }
    for spec in window_functions {
        let lifted = nodedb_sql::planner::window::is_window_value_key(&spec.alias);
        if !lifted && !names.contains(&spec.alias) {
            names.push(spec.alias.clone());
        }
    }
    Ok(names)
}

/// Lower outer ORDER BY keys for the row-post-processing tail.
///
/// The tail evaluates each key against the gathered rows, so a computed key
/// (`ORDER BY 100 / weight`) sorts by its value rather than having to be
/// projected in the subquery first.
///
/// `merged_doc_body` selects the column-naming convention of the rows the tail
/// will see: a join / lateral body prefixes every column with its table alias,
/// so its keys must be qualified to resolve. Column references that carry no
/// table qualifier lower identically either way.
pub(super) fn lower_subquery_sort_keys(
    keys: &[SortKey],
    merged_doc_body: bool,
) -> Vec<SortKeySpec> {
    if merged_doc_body {
        return keys
            .iter()
            .map(|k| SortKeySpec {
                expr: super::expr::sql_expr_to_bridge_expr_qualified(&k.expr),
                ascending: k.ascending,
                nulls_first: k.nulls_first,
            })
            .collect();
    }
    super::expr::convert_sort_keys(keys)
}
