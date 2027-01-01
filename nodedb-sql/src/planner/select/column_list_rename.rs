// SPDX-License-Identifier: Apache-2.0

//! Positional column alias lists on CTEs and derived tables:
//! `WITH q(u, v) AS (...)` and `FROM (...) AS q(u, v)`.

use crate::error::{Result, SqlError};
use crate::types::*;

use super::derived_output::{is_star, output_name, rekey_join_output, tail};
use super::derived_star;

/// The rows of the body of relation `name`, keyed by its output names once
/// the alias column list `declared` renames them by position.
///
/// `output` holds the columns the body's rows carry, in order, and `open` says
/// that the rows can hold more. With no list, a body that selects a star takes
/// its own output names, as [`derived_star::own_names`] decides.
pub(crate) fn body_under_column_list(
    body: SqlPlan,
    name: &str,
    output: &[ColumnInfo],
    open: bool,
    declared: &[String],
) -> Result<SqlPlan> {
    let own_names;
    let declared = if declared.is_empty() {
        match derived_star::own_names(&body, output, open) {
            Some(names) => {
                own_names = names;
                own_names.as_slice()
            }
            None => return Ok(rekey_join_output(body)),
        }
    } else {
        declared
    };
    if output.is_empty() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "relation '{name}' has a column alias list, and its body selects no named \
                 column. Name the columns in the body SELECT"
            ),
        });
    }
    if declared.len() > output.len() {
        return Err(SqlError::InvalidColumnReference {
            detail: format!(
                "table \"{name}\" has {} columns available but {} columns specified",
                output.len(),
                declared.len()
            ),
            secondary: None,
        });
    }
    let names: Vec<String> = output
        .iter()
        .enumerate()
        .map(|(index, column)| declared.get(index).unwrap_or(&column.name).clone())
        .collect();
    // Rename the body's own SELECT list directly when every item is a single
    // column or expression. This keeps distinct columns apart even when the
    // body gives two items the same name (e.g. `SELECT x.n, x.n` or
    // `SELECT x.n, y.n ... ORDER BY x.k DESC`) and avoids an extra renaming
    // tail over nested CTE / derived-table bodies.
    let body = match rename_body_projection(body, &names) {
        Ok(renamed) => return Ok(renamed),
        Err(body) => rekey_join_output(*body),
    };
    // Any remaining body (e.g. an aggregate or set operation) keys values by
    // output name alone, so two columns of one name hold one value there.
    if let Some(twice) = output
        .iter()
        .enumerate()
        .find_map(|(i, c)| output[..i].iter().any(|b| b.name == c.name).then_some(c))
    {
        return Err(SqlError::Unsupported {
            detail: format!(
                "relation '{name}' has a column alias list, and its body gives two columns the \
                 name '{}'. Alias one of them in the body SELECT",
                twice.name
            ),
        });
    }
    let body = super::side_star_body(&body).unwrap_or(body);
    let sources: Vec<SqlExpr> = match emitted_names(&body) {
        Some(emitted) if emitted.len() == output.len() => emitted
            .into_iter()
            .map(|name| SqlExpr::Column { table: None, name })
            .collect(),
        _ => output
            .iter()
            .map(|column| derived_star::source_of(&body, &column.name))
            .collect(),
    };
    let projection = sources
        .into_iter()
        .zip(names)
        .map(|(expr, alias)| Projection::Computed { expr, alias })
        .collect();
    Ok(tail(body, projection))
}

/// Rename the body's own projection to `names` by position when the plan
/// evaluates its SELECT list cleanly. Returns `Err(body)` untouched when a
/// fallback tail is required (stars, window functions, aggregates, set ops).
fn rename_body_projection(
    body: SqlPlan,
    names: &[String],
) -> std::result::Result<SqlPlan, Box<SqlPlan>> {
    match body {
        SqlPlan::Cte(CtePlan { definitions, outer }) => match rename_body_projection(*outer, names)
        {
            Ok(renamed) => Ok(SqlPlan::Cte(CtePlan {
                definitions,
                outer: Box::new(renamed),
            })),
            Err(outer) => Err(Box::new(SqlPlan::Cte(CtePlan { definitions, outer }))),
        },
        SqlPlan::Join {
            left,
            right,
            on,
            join_type,
            condition,
            limit,
            projection,
            filters,
        } => match rename_projection_items(&projection, names) {
            Some(projection) => Ok(SqlPlan::Join {
                left,
                right,
                on,
                join_type,
                condition,
                limit,
                projection,
                filters,
            }),
            None => Err(Box::new(SqlPlan::Join {
                left,
                right,
                on,
                join_type,
                condition,
                limit,
                projection,
                filters,
            })),
        },
        SqlPlan::Subquery {
            mut input,
            filters,
            projection,
            window_functions,
            sort_keys,
            offset,
            distinct,
            limit,
        } => {
            if window_functions.is_empty() && !projection.is_empty() {
                if let Some(renamed) = rename_projection_items(&projection, names) {
                    return Ok(SqlPlan::Subquery {
                        input,
                        filters,
                        projection: renamed,
                        window_functions,
                        sort_keys,
                        offset,
                        distinct,
                        limit,
                    });
                }
            } else if window_functions.is_empty()
                && projection.is_empty()
                && let SqlPlan::Join {
                    projection: ref mut join_proj,
                    ..
                } = *input
                && join_proj.len() == names.len()
            {
                let renamed = if join_proj.iter().any(is_star) {
                    None
                } else if has_colliding_computed_alias(join_proj) {
                    let orig = std::mem::take(join_proj);
                    match rename_projection_items(&orig, names) {
                        Some(r) => Some(r),
                        None => {
                            *join_proj = orig;
                            None
                        }
                    }
                } else {
                    let after_join = super::post_process::read_evaluated_values(join_proj.clone());
                    rename_projection_items(&after_join, names)
                };
                if let Some(renamed) = renamed {
                    return Ok(SqlPlan::Subquery {
                        input,
                        filters,
                        projection: renamed,
                        window_functions,
                        sort_keys,
                        offset,
                        distinct,
                        limit,
                    });
                }
            }
            Err(Box::new(SqlPlan::Subquery {
                input,
                filters,
                projection,
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
            }))
        }
        SqlPlan::Scan {
            collection,
            alias,
            engine,
            filters,
            projection,
            sort_keys,
            limit,
            offset,
            distinct,
            window_functions,
            temporal,
        } => {
            if window_functions.is_empty()
                && let Some(renamed) = rename_projection_items(&projection, names)
            {
                return Ok(SqlPlan::Scan {
                    collection,
                    alias,
                    engine,
                    filters,
                    projection: renamed,
                    sort_keys,
                    limit,
                    offset,
                    distinct,
                    window_functions,
                    temporal,
                });
            }
            Err(Box::new(SqlPlan::Scan {
                collection,
                alias,
                engine,
                filters,
                projection,
                sort_keys,
                limit,
                offset,
                distinct,
                window_functions,
                temporal,
            }))
        }
        // `PointGet` and `DocumentIndexLookup` do not evaluate computed
        // columns on the leaf, so emit full rows from the leaf and project the
        // renamed columns in a tail above it.
        SqlPlan::PointGet {
            collection,
            alias,
            engine,
            key_column,
            key_value,
            projection,
        } => match rename_projection_items(&projection, names) {
            Some(renamed) => Ok(tail(
                SqlPlan::PointGet {
                    collection,
                    alias,
                    engine,
                    key_column,
                    key_value,
                    projection: Vec::new(),
                },
                renamed,
            )),
            None => Err(Box::new(SqlPlan::PointGet {
                collection,
                alias,
                engine,
                key_column,
                key_value,
                projection,
            })),
        },
        SqlPlan::DocumentIndexLookup(mut lookup) => {
            if lookup.window_functions.is_empty()
                && let Some(renamed) = rename_projection_items(&lookup.projection, names)
            {
                lookup.projection.clear();
                return Ok(tail(SqlPlan::DocumentIndexLookup(lookup), renamed));
            }
            Err(Box::new(SqlPlan::DocumentIndexLookup(lookup)))
        }
        SqlPlan::ConstantResult {
            columns,
            values,
            cast_types,
            volatile,
        } if columns.len() == names.len() => Ok(SqlPlan::ConstantResult {
            columns: names.to_vec(),
            values,
            cast_types,
            volatile,
        }),
        other => Err(Box::new(other)),
    }
}

/// Rename each projection item to the corresponding name in `names`.
/// Returns `None` when lengths differ or an item is a star or CP-computed.
fn rename_projection_items(projection: &[Projection], names: &[String]) -> Option<Vec<Projection>> {
    if projection.len() != names.len() {
        return None;
    }
    projection
        .iter()
        .zip(names)
        .map(|(item, name)| renamed_item(item, name))
        .collect()
}

/// True when any `Projection::Computed` alias appears more than once as an
/// emitted key in `projection`, meaning the join's own evaluation would
/// collapse two entries into one key.
fn has_colliding_computed_alias(projection: &[Projection]) -> bool {
    projection.iter().any(|item| {
        let Projection::Computed { alias, .. } = item else {
            return false;
        };
        projection
            .iter()
            .filter(|other| match other {
                Projection::Computed { alias: a, .. } | Projection::CpComputed { alias: a, .. } => {
                    a == alias
                }
                Projection::Column(col) => col == alias,
                Projection::Star | Projection::QualifiedStar(_) => false,
            })
            .count()
            > 1
    })
}

/// The key each output column of `body` is emitted under, in order. `None`
/// for a body with no SELECT list of its own, or with a star in it.
///
/// An unaliased expression is keyed by its text over the relation, `n + 1`,
/// while the output column is named by its text as written, `x.n + 1`. An
/// aggregate is keyed the same way: `max(n)` for `max(x.n)`.
pub(super) fn emitted_names(body: &SqlPlan) -> Option<Vec<String>> {
    match body {
        SqlPlan::Cte(CtePlan { outer, .. }) => return emitted_names(outer),
        SqlPlan::Subquery {
            input, projection, ..
        } if projection.is_empty() => return emitted_names(input),
        SqlPlan::Aggregate {
            group_by,
            group_by_aliases,
            output_order,
            aggregates,
            ..
        } => {
            return crate::planner::agg_naming::aggregate_row_columns(
                group_by,
                group_by_aliases,
                aggregates,
                output_order,
            );
        }
        _ => {}
    }
    let mut body = body.clone();
    let projection = super::post_process::body_projection_mut(&mut body)?;
    if projection.is_empty() {
        return None;
    }
    projection
        .iter()
        .map(|item| output_name(item).map(str::to_string))
        .collect()
}

/// `item` emitted as `name`. `None` for an item that is no single column.
fn renamed_item(item: &Projection, name: &str) -> Option<Projection> {
    output_name(item)?;
    let expr = match item {
        Projection::Column(column) => match column.rsplit_once('.') {
            Some((table, column)) => SqlExpr::Column {
                table: Some(table.to_string()),
                name: column.to_string(),
            },
            None => SqlExpr::Column {
                table: None,
                name: column.clone(),
            },
        },
        Projection::Computed { expr, .. } => expr.clone(),
        Projection::Star | Projection::QualifiedStar(_) | Projection::CpComputed { .. } => {
            return None;
        }
    };
    Some(Projection::Computed {
        expr,
        alias: name.to_string(),
    })
}

#[cfg(test)]
mod tests {
    use crate::types::{CollectionInfo, ColumnInfo, EngineType, Projection, SqlDataType, SqlPlan};
    use crate::valid_time::test_catalog::{Catalog, plan};

    fn catalog() -> Catalog {
        let col = |name: &str, data_type: SqlDataType, is_primary_key: bool| ColumnInfo {
            name: name.into(),
            data_type,
            nullable: !is_primary_key,
            is_primary_key,
            default: None,
            raw_type: None,
            int_width: None,
            float_width: None,
        };
        let tbl = |name: &str| CollectionInfo {
            name: name.into(),
            engine: EngineType::DocumentStrict,
            columns: vec![
                col("id", SqlDataType::Int64, true),
                col("k", SqlDataType::String, false),
                col("n", SqlDataType::Int64, false),
            ],
            primary_key: Some("id".into()),
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: false,
            text_indexes: None,
            vector_indexes: None,
        };
        Catalog(vec![tbl("a"), tbl("b")])
    }

    #[test]
    fn nested_derived_column_alias_list_renames_outer_expressions_in_place() {
        let cat = catalog();
        let sql = "SELECT u, v FROM (SELECT z.u + 10, z.v + 20 \
                   FROM (SELECT x.n + 1, x.id FROM a x) AS z(u, v)) AS q(u, v) ORDER BY v";
        let planned = plan(sql, &cat).expect("plans cleanly");
        let SqlPlan::Cte(cte) = planned else {
            panic!("expected outer CTE, got {planned:?}");
        };
        let q_def = &cte.definitions[0].1;
        let SqlPlan::Cte(inner_cte) = q_def else {
            panic!("expected inner CTE for q, got {q_def:?}");
        };
        let SqlPlan::Scan { projection, .. } = inner_cte.outer.as_ref() else {
            panic!("expected Scan for q outer, got {:?}", inner_cte.outer);
        };
        assert!(
            matches!(
                projection.as_slice(),
                [
                    Projection::Computed { alias: a0, .. },
                    Projection::Computed { alias: a1, .. }
                ] if a0 == "u" && a1 == "v"
            ),
            "expected q outer Scan renamed to u, v directly, got {projection:?}"
        );
    }

    #[test]
    fn duplicate_columns_under_distinct_column_alias_list_plan_cleanly() {
        let cat = catalog();
        for sql in [
            "WITH q(u, v) AS (SELECT x.n, x.n FROM a x) SELECT u, v FROM q ORDER BY u",
            "WITH q(u, v) AS (SELECT x.n, x.n FROM a x WHERE x.id = 1) SELECT u, v FROM q",
            "WITH q(u, v) AS (SELECT x.id AS c, x.n AS c FROM a x) SELECT u, v FROM q ORDER BY u",
            "WITH q(u, v) AS (SELECT x.n, y.n FROM a x JOIN b y ON x.id = y.id ORDER BY x.k DESC) \
             SELECT u, v FROM q",
            "WITH q(u, v) AS (SELECT x.n, y.n FROM a x JOIN b y ON x.id = y.id ORDER BY x.n DESC) \
             SELECT u, v FROM q",
            "WITH q(u, v) AS (SELECT 1, 1) SELECT u, v FROM q",
        ] {
            plan(sql, &cat).unwrap_or_else(|e| panic!("expected `{sql}` to plan, got {e}"));
        }
    }
}
