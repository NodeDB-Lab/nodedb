// SPDX-License-Identifier: Apache-2.0

//! The names the rows of a CTE or derived-table body are keyed by.
//!
//! The outer query reads a body by its output names. A star hides them: a
//! join's merged rows hold `t.id`, and beside a star a renamed column writes
//! no value. So a star over relations with a closed schema is listed here,
//! column by column, from the origin the resolver gives each output column.
//! `SELECT t.*, r.name AS w` plans as `SELECT t.id, t.n, r.name AS w` does.
//!
//! A star over an open schema stays, because its rows can hold columns no
//! list names.

use super::derived_output::{is_star, output_name, tail};
use crate::resolver::derived::{BodyOutput, ColumnOrigin};
use crate::resolver::row_keys::row_keys;
use crate::types::*;

/// The row keys `body` takes when its alias lists no names.
///
/// `None` for a body whose rows already hold each column by its name. A body
/// with a star the list hides, with an entry keyed by its own text, or with
/// two columns of one name takes the keys that [`row_keys`] gives.
pub(super) fn own_names(body: &SqlPlan, output: &BodyOutput) -> Option<Vec<String>> {
    if output.open || output.columns.is_empty() || body.carries_search_cells() {
        return None;
    }
    let keys = row_keys(output.columns.iter().map(|column| column.name.as_str()));
    let shares_a_name = || {
        keys.iter()
            .zip(&output.columns)
            .any(|(key, column)| *key != column.name)
    };
    let keyed_otherwise = || {
        emitted_names(body).is_some_and(|emitted| {
            emitted.len() == output.columns.len()
                && emitted
                    .iter()
                    .zip(&output.columns)
                    .any(|(key, column)| *key != column.name)
        })
    };
    (hides_names(body) || shares_a_name() || keyed_otherwise()).then_some(keys)
}

/// What a tail over `body` reads for each output column, by the keys the rows
/// of `body` hold. `None` when two entries share one key, so the rows hold one
/// value for both.
pub(super) fn tail_reads_of(body: &SqlPlan, output: &BodyOutput) -> Option<Vec<SqlExpr>> {
    let bare = |name: String| SqlExpr::Column { table: None, name };
    if let Some(emitted) = emitted_names(body).filter(|keys| keys.len() == output.columns.len()) {
        let shared = emitted
            .iter()
            .enumerate()
            .any(|(index, key)| emitted[..index].contains(key));
        return (!shared).then(|| emitted.into_iter().map(bare).collect());
    }
    let merged = returns_merged_rows(first_branch(body));
    Some(
        output
            .columns
            .iter()
            .zip(&output.origins)
            .map(|(column, origin)| match origin {
                // The whole key, so no reader has to know that the rows come
                // from a join.
                ColumnOrigin::Star { qualifier, key } if merged => {
                    bare(format!("{qualifier}.{key}"))
                }
                ColumnOrigin::Star { key, .. } => bare(key.clone()),
                ColumnOrigin::Entry => bare(column.name.clone()),
            })
            .collect(),
    )
}

/// `body` with each star of its SELECT list written out column by column.
///
/// A body with no star, or with a list that does not pair with `output`,
/// returns unchanged. The caller leaves out a body whose star can reach
/// columns `output` does not list.
pub(super) fn with_listed_stars(body: SqlPlan, output: &BodyOutput) -> SqlPlan {
    if body.carries_search_cells() {
        return body;
    }
    match body {
        SqlPlan::Cte(CtePlan { definitions, outer }) => SqlPlan::Cte(CtePlan {
            definitions,
            outer: Box::new(with_listed_stars(*outer, output)),
        }),
        // A tail with no list passes the rows of its input through, and its
        // sort and filters can read a field the list leaves out. So the tail
        // takes the list, and the input keeps whole rows.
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
            let merged = returns_merged_rows(&input);
            let passes_list = projection.is_empty();
            let own = if passes_list {
                passed_list(&input)
            } else {
                Some(projection.clone())
            };
            let listed = own.and_then(|list| listed(&list, output, merged));
            if passes_list
                && listed.is_some()
                && let Some(list) = super::post_process::body_projection_mut(&mut input)
            {
                list.retain(is_star);
            }
            SqlPlan::Subquery {
                input,
                filters,
                projection: listed.unwrap_or(projection),
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
            }
        }
        mut plan => {
            let merged = returns_merged_rows(&plan);
            let evaluates_list = matches!(plan, SqlPlan::Join { .. } | SqlPlan::Scan { .. });
            let Some(list) = super::post_process::body_projection_mut(&mut plan) else {
                return plan;
            };
            let Some(listed) = listed(list, output, merged) else {
                return plan;
            };
            if evaluates_list {
                *list = listed;
                return plan;
            }
            // Every other read emits whole rows and evaluates no entry.
            list.clear();
            tail(plan, listed)
        }
    }
}

/// `body`, whose star reaches columns no list names, with each renamed column
/// beside that star writing its value.
///
/// A renamed column beside a star reads its source and writes nothing, so no
/// reader finds it by its output name. It becomes an evaluated entry, which
/// writes its value.
pub(super) fn with_written_renames(body: SqlPlan) -> SqlPlan {
    if body.carries_search_cells() {
        return body;
    }
    match body {
        SqlPlan::Cte(CtePlan { definitions, outer }) => SqlPlan::Cte(CtePlan {
            definitions,
            outer: Box::new(with_written_renames(*outer)),
        }),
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
            let passes_list = projection.is_empty();
            let own = if passes_list {
                passed_list(&input)
            } else {
                Some(projection.clone())
            };
            let named = own.and_then(|list| written_renames(&list));
            if passes_list
                && named.is_some()
                && let Some(list) = super::post_process::body_projection_mut(&mut input)
            {
                list.retain(is_star);
            }
            SqlPlan::Subquery {
                input,
                filters,
                projection: named.unwrap_or(projection),
                window_functions,
                sort_keys,
                offset,
                distinct,
                limit,
            }
        }
        mut plan => {
            let merged = returns_merged_rows(&plan);
            let Some(list) = super::post_process::body_projection_mut(&mut plan) else {
                return plan;
            };
            let Some(named) = written_renames(list) else {
                return plan;
            };
            // A read of one relation emits whole rows with no list.
            if merged {
                list.retain(is_star);
            } else {
                list.clear();
            }
            tail(plan, named)
        }
    }
}

/// `list` with each renamed column evaluated. `None` when it holds no star,
/// or no renamed column beside it.
fn written_renames(list: &[Projection]) -> Option<Vec<Projection>> {
    let renames = |item: &Projection| matches!(item, Projection::Computed { expr: SqlExpr::Column { name, .. }, .. } if name != "*");
    let evaluated_later = |item: &Projection| matches!(item, Projection::CpComputed { .. });
    if !list.iter().any(is_star) || !list.iter().any(renames) || list.iter().any(evaluated_later) {
        return None;
    }
    Some(
        list.iter()
            .map(|item| match item {
                Projection::Computed { expr, alias } if renames(item) => Projection::Computed {
                    // COALESCE of one value is that value, with its type.
                    expr: SqlExpr::Function {
                        name: "coalesce".to_string(),
                        args: vec![expr.clone()],
                        distinct: false,
                    },
                    alias: alias.clone(),
                },
                other => other.clone(),
            })
            .collect(),
    )
}

/// Whether the rows of `body` are a join's merged rows, read whole by a star.
pub(crate) fn emits_merged_star(body: &SqlPlan) -> bool {
    let body = first_branch(body);
    let list = super::post_process::body_projection_mut(&mut body.clone()).cloned();
    returns_merged_rows(body)
        && list.is_some_and(|list| list.is_empty() || list.iter().any(is_star))
}

/// The list a tail with no list of its own passes through from `input`.
fn passed_list(input: &SqlPlan) -> Option<Vec<Projection>> {
    match input {
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_) => {
            super::post_process::body_projection_mut(&mut input.clone()).cloned()
        }
        _ => None,
    }
}

/// `list` with each star replaced by the columns `output` gives it. `None`
/// when `list` holds no star, or when the two do not pair.
fn listed(list: &[Projection], output: &BodyOutput, merged: bool) -> Option<Vec<Projection>> {
    let whole_join = list.is_empty() && merged;
    let list = if whole_join {
        &[Projection::Star]
    } else {
        list
    };
    let stars = list.iter().filter(|item| is_star(item)).count();
    let has_unlisted = |item: &Projection| matches!(item, Projection::CpComputed { .. });
    if stars == 0 || list.iter().any(has_unlisted) {
        return None;
    }
    let mut columns = output.columns.iter().zip(&output.origins).peekable();
    let mut listed = Vec::with_capacity(output.columns.len());
    for item in list {
        // How many columns this star lists. A whole-row star beside another
        // star has no boundary in the output.
        let side = match item {
            Projection::Star if stars == 1 => None,
            Projection::QualifiedStar(side) => Some(side.as_str()),
            Projection::Star => return None,
            _ => {
                columns.next()?;
                listed.push(item.clone());
                continue;
            }
        };
        while let Some((column, origin)) = columns.next_if(|(_, origin)| match (side, origin) {
            (None, ColumnOrigin::Star { .. }) => true,
            (Some(side), ColumnOrigin::Star { qualifier, .. }) => qualifier == side,
            (_, ColumnOrigin::Entry) => false,
        }) {
            let ColumnOrigin::Star { qualifier, key } = origin else {
                return None;
            };
            // The name of an entry with no alias can hold a dot, which is no
            // qualifier: `max(t.n)`.
            listed.push(Projection::Computed {
                expr: SqlExpr::Column {
                    table: merged.then(|| qualifier.clone()),
                    name: key.clone(),
                },
                alias: column.name.clone(),
            });
        }
    }
    columns.next().is_none().then_some(listed)
}

/// Whether the SELECT list of `body` holds a star that hides output names:
/// one beside another entry, or one over merged rows.
fn hides_names(body: &SqlPlan) -> bool {
    let body = first_branch(body);
    let Some(list) = super::post_process::body_projection_mut(&mut body.clone()).cloned() else {
        return false;
    };
    let merged = returns_merged_rows(body);
    (merged && list.is_empty()) || list.iter().any(is_star) && (list.len() > 1 || merged)
}

/// The plan whose SELECT list names the rows of `body`. The rows of a set
/// operation are keyed by its first branch.
pub(super) fn first_branch(body: &SqlPlan) -> &SqlPlan {
    match body {
        SqlPlan::Cte(CtePlan { outer, .. }) => first_branch(outer),
        SqlPlan::Subquery {
            input, projection, ..
        } if projection.is_empty() => first_branch(input),
        SqlPlan::Union { inputs, .. } => inputs.first().map_or(body, first_branch),
        SqlPlan::Intersect { left, .. } | SqlPlan::Except { left, .. } => first_branch(left),
        _ => body,
    }
}

/// Whether the rows of `plan` are a join's merged rows, which key each field
/// `qualifier.column`.
fn returns_merged_rows(plan: &SqlPlan) -> bool {
    let passes_rows = match plan {
        SqlPlan::Subquery { projection, .. } => {
            projection.is_empty() || projection.iter().any(is_star)
        }
        _ => true,
    };
    passes_rows
        && match plan {
            SqlPlan::Subquery { input, .. } => returns_merged_rows(input),
            plan => reads_join_rows(plan),
        }
}

/// Whether the SELECT list of `plan` reads the rows of a join, which key each
/// column `qualifier.column`.
///
/// Every plan has an arm, so a new one does not compile until it answers.
fn reads_join_rows(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_) => true,
        SqlPlan::Subquery { input, .. } => reads_join_rows(input),
        SqlPlan::Cte(CtePlan { outer, .. }) => reads_join_rows(outer),
        // The arms of a set operation write row keys, and an aggregate names
        // its own rows.
        SqlPlan::Union { .. }
        | SqlPlan::Intersect { .. }
        | SqlPlan::Except { .. }
        | SqlPlan::Aggregate { .. }
        | SqlPlan::ConstantResult { .. }
        | SqlPlan::Scan { .. }
        | SqlPlan::PointGet { .. }
        | SqlPlan::DocumentIndexLookup(_)
        | SqlPlan::RangeScan(_)
        | SqlPlan::TimeseriesScan(_)
        | SqlPlan::VectorSearch { .. }
        | SqlPlan::MultiVectorSearch { .. }
        | SqlPlan::SparseSearch { .. }
        | SqlPlan::TextSearch(_)
        | SqlPlan::HybridSearch(_)
        | SqlPlan::HybridSearchTriple(_)
        | SqlPlan::SpatialScan { .. }
        | SqlPlan::RecursiveScan(_)
        | SqlPlan::RecursiveValue { .. }
        | SqlPlan::ArraySlice { .. }
        | SqlPlan::ArrayAgg { .. }
        | SqlPlan::ArrayElementwise { .. }
        | SqlPlan::Insert { .. }
        | SqlPlan::KvInsert { .. }
        | SqlPlan::Upsert { .. }
        | SqlPlan::InsertSelect { .. }
        | SqlPlan::Update { .. }
        | SqlPlan::UpdateFrom { .. }
        | SqlPlan::Delete { .. }
        | SqlPlan::Truncate { .. }
        | SqlPlan::Merge { .. }
        | SqlPlan::TimeseriesIngest { .. }
        | SqlPlan::VectorPrimaryInsert { .. }
        | SqlPlan::VectorPrimaryDelete { .. }
        | SqlPlan::VectorPrimaryUpdate { .. }
        | SqlPlan::VectorPrimaryTruncate { .. }
        | SqlPlan::CreateArray { .. }
        | SqlPlan::DropArray { .. }
        | SqlPlan::AlterArray { .. }
        | SqlPlan::InsertArray { .. }
        | SqlPlan::DeleteArray { .. }
        | SqlPlan::ArrayFlush { .. }
        | SqlPlan::ArrayCompact { .. }
        | SqlPlan::CreateIndex { .. }
        | SqlPlan::DropIndex { .. } => false,
    }
}

/// Whether the SELECT list of `body` already writes `names`, in order.
pub(super) fn emits_exactly(body: &SqlPlan, names: &[String]) -> bool {
    let mut body = body.clone();
    super::post_process::body_projection_mut(&mut body).is_some_and(|list| {
        list.len() == names.len()
            && list.iter().zip(names).all(|(item, name)| match item {
                // A qualified column is keyed by its qualifier too.
                Projection::Column(key) => key == name && !key.contains('.'),
                Projection::Computed { alias, .. } => alias == name,
                _ => false,
            })
    })
}

/// The key each output column of `body` is emitted under, in order. `None`
/// for a body with no SELECT list of its own, or with a star in it.
///
/// This is the key the rows hold and not the name the query gives. A body
/// whose keys are not its output names is renamed by its caller, so this one
/// answer decides what every reader finds.
///
/// An unaliased expression is keyed by its text over the relation, `n + 1`,
/// while the output column is named by its text as written, `x.n + 1`. An
/// aggregate is keyed the same way: `max(n)` for `max(x.n)`.
pub(super) fn emitted_names(body: &SqlPlan) -> Option<Vec<String>> {
    match first_branch(body) {
        SqlPlan::Aggregate {
            group_by,
            group_by_aliases,
            output_order,
            aggregates,
            ..
        } => crate::planner::agg_naming::aggregate_row_columns(
            group_by,
            group_by_aliases,
            aggregates,
            output_order,
        ),
        SqlPlan::TimeseriesScan(scan) if !scan.output.is_empty() => scan
            .output
            .iter()
            .map(|column| Some(column.key_and_name(&scan.aggregates)?.1))
            .collect(),
        plan => {
            let joined = reads_join_rows(plan);
            super::post_process::body_projection_mut(&mut plan.clone())
                .filter(|list| !list.is_empty())?
                .iter()
                .map(|item| match item {
                    // A join keys a column by its relation, and a tail over
                    // the join passes that key on.
                    Projection::Column(key) if joined => Some(key.clone()),
                    item => output_name(item).map(str::to_string),
                })
                .collect()
        }
    }
}
