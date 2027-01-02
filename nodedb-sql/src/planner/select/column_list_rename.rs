// SPDX-License-Identifier: Apache-2.0

//! Positional column alias lists on CTEs and derived tables:
//! `WITH q(u, v) AS (...)` and `FROM (...) AS q(u, v)`.

use crate::error::{Result, SqlError};
use crate::types::*;

use super::body_names::{
    emits_exactly, first_branch, own_names, tail_reads_of, with_listed_stars, with_written_renames,
};
use super::derived_output::{is_star, output_name, rekey_join_output, tail};
use super::post_process::body_projection_mut;
use crate::planner::nested_projection::holds_cp_entry;
use crate::resolver::derived::BodyOutput;
use crate::resolver::row_keys::row_keys;

/// The rows of the body of relation `name`, keyed by its output names once
/// the alias column list `declared` renames them by position.
///
/// `output` holds the columns the body returns. With no list, a body whose
/// rows keep other keys takes its own output names, as [`own_names`] decides.
pub(crate) fn body_under_column_list(
    body: SqlPlan,
    name: &str,
    output: &BodyOutput,
    declared: &[String],
) -> Result<SqlPlan> {
    let own;
    let declared = if !declared.is_empty() {
        declared
    } else if !output.open && is_set_operation(&body) {
        // Each branch took its row keys when it was planned.
        if output.columns.is_empty() || !evaluates_later(&body) {
            return Ok(body);
        }
        declared
    } else {
        match own_names(&body, output) {
            Some(names) => {
                own = names;
                own.as_slice()
            }
            None if output.open => {
                return Ok(rekey_join_output(with_written_renames(body)));
            }
            None => return Ok(rekey_join_output(body)),
        }
    };
    let columns = output.columns.as_slice();
    if columns.is_empty() {
        return Err(SqlError::Unsupported {
            detail: format!(
                "relation '{name}' has a column alias list, and its body selects no named \
                 column. Name the columns in the body SELECT"
            ),
        });
    }
    if declared.len() > columns.len() {
        return Err(SqlError::InvalidColumnReference {
            detail: format!(
                "table \"{name}\" has {} columns available but {} columns specified",
                columns.len(),
                declared.len()
            ),
            secondary: None,
        });
    }
    let names: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(index, column)| declared.get(index).unwrap_or(&column.name).clone())
        .collect();
    // A list that renames some columns can repeat the name of another one.
    // Names that are keys already stay as they are.
    let names = row_keys(names.iter().map(String::as_str));
    if is_set_operation(&body) {
        // The rows hold each column by its name, or by its key when two
        // columns share the name.
        let keys = row_keys(columns.iter().map(|column| column.name.as_str()));
        // A branch that reads undeclared fields keeps whole rows, which hold
        // one value under a shared name.
        let shares_a_name = || {
            keys.iter()
                .zip(columns)
                .any(|(key, column)| *key != column.name)
        };
        if output.open && shares_a_name() {
            return Err(one_value_for_both(name));
        }
        if keys == names && !evaluates_later(&body) {
            return Ok(body);
        }
        let projection = keys
            .into_iter()
            .zip(names)
            .map(|(key, alias)| Projection::Computed {
                expr: SqlExpr::Column {
                    table: None,
                    name: key,
                },
                alias,
            })
            .collect();
        return Ok(tail(body, projection));
    }
    let body = with_listed_stars(body, output);
    if emits_exactly(&body, &names) {
        return Ok(body);
    }
    // Rename the body's own SELECT list directly when every item is a single
    // column or expression. This keeps distinct columns apart even when the
    // body gives two items the same name (e.g. `SELECT x.n, x.n` or
    // `SELECT x.n, y.n ... ORDER BY x.k DESC`) and avoids an extra renaming
    // tail over nested CTE / derived-table bodies.
    let body = match rename_body_projection(body, &names) {
        Ok(renamed) => return Ok(renamed),
        Err(body) => rekey_join_output(*body),
    };
    // Any other body, such as an aggregate or a set operation, keeps its rows.
    // A tail over it reads them by their keys and writes the names.
    let Some(reads) = tail_reads_of(&body, output) else {
        return list_in_a_tail(body, &names).ok_or_else(|| one_value_for_both(name));
    };
    let projection = reads
        .into_iter()
        .zip(names)
        .map(|(expr, alias)| Projection::Computed { expr, alias })
        .collect();
    Ok(tail(body, projection))
}

/// `body`, a timeseries read of plain rows, with its SELECT list moved into a
/// tail that writes `names`. The scan keys its columns by name, so its own
/// list holds one value under a shared name.
fn list_in_a_tail(body: SqlPlan, names: &[String]) -> Option<SqlPlan> {
    let SqlPlan::TimeseriesScan(mut scan) = body else {
        return None;
    };
    if !scan.aggregates.is_empty() || !scan.group_by.is_empty() || !scan.output.is_empty() {
        return None;
    }
    let renamed = rename_projection_items(&scan.projection, names)?;
    scan.projection.clear();
    Some(tail(SqlPlan::TimeseriesScan(scan), renamed))
}

fn one_value_for_both(name: &str) -> SqlError {
    SqlError::Unsupported {
        detail: format!(
            "relation '{name}' gives two columns one name, and its rows keep one value for \
             both. Alias one of them in the body SELECT"
        ),
    }
}

/// Whether `body` returns the rows of a set operation as they are.
fn is_set_operation(body: &SqlPlan) -> bool {
    match body {
        SqlPlan::Union { .. } | SqlPlan::Intersect { .. } | SqlPlan::Except { .. } => true,
        SqlPlan::Cte(CtePlan { outer, .. }) => is_set_operation(outer),
        SqlPlan::Subquery {
            input,
            projection,
            window_functions,
            ..
        } => projection.is_empty() && window_functions.is_empty() && is_set_operation(input),
        _ => false,
    }
}

/// Whether the first branch of the set operation `body` leaves entries of its
/// SELECT list to the operation. Their values have row keys of their own, so a
/// tail writes them under the column names.
fn evaluates_later(body: &SqlPlan) -> bool {
    body_projection_mut(&mut first_branch(body).clone()).is_some_and(|list| holds_cp_entry(list))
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
            if !projection.is_empty() {
                if let Some(renamed) = rename_beside_windows(&projection, names, &window_functions)
                {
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

/// [`rename_projection_items`] for a tail that can evaluate window functions.
/// The entry that reads a window keeps its item, and is not renamed.
fn rename_beside_windows(
    projection: &[Projection],
    names: &[String],
    windows: &[WindowSpec],
) -> Option<Vec<Projection>> {
    let renamed = rename_projection_items(projection, names)?;
    projection
        .iter()
        .zip(names)
        .zip(renamed)
        .map(|((item, name), renamed)| {
            let window = output_name(item)
                .filter(|output| windows.iter().any(|window| window.alias == *output));
            match window {
                Some(output) => (output == name).then(|| item.clone()),
                None => Some(renamed),
            }
        })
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
