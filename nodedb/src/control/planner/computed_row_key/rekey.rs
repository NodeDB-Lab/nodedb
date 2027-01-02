// SPDX-License-Identifier: BUSL-1.1

//! Rekey the evaluated entries of one SELECT list beside a star.

use nodedb_query::expr::is_relation_row_key;
use nodedb_sql::types::plan::referenced_columns;
use nodedb_sql::types::{JoinType, Projection, SortKey, SqlExpr, SqlPlan, WindowSpec};

use super::key::{computed_display_name, computed_row_key};

/// Each output name a plan's rows carry under another key, with that key.
pub(super) type RowKeys = Vec<(String, String)>;

/// Rekey the evaluated entries of `projection` when it holds a star, when
/// two of its entries share an output name, or when an evaluated entry's
/// alias names a column another entry reads. Return each alias with its key.
///
/// An evaluated value written under its alias meets any field of that name.
/// A grouped SELECT can list the key `a` and the value `b + 1 AS a`. Its tail
/// then reads the group row's `a` and writes the value under `a` again.
/// `SELECT a + b AS a, a AS z` reads the stored `a` beside the value `a`.
///
/// A renamed column (`a AS x`) reads its source column and writes nothing,
/// so it keeps its alias. An entry under the row key of a relation's column
/// keeps that key, which no other entry has. A window spec that names a rekeyed alias follows
/// it, and so does a bare sort key on that window's alias.
///
/// A bare sort key on any other name reads a field the rows carry. The
/// planner sorts by an evaluated entry's expression, never by its alias. So
/// beside `*, b + 1 AS a`, the key `a` reads the stored column `a`.
pub(super) fn rekey_projection(
    projection: &mut [Projection],
    windows: &mut [WindowSpec],
    sort_keys: &mut [SortKey],
) -> RowKeys {
    let has_star = projection
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    if !has_star && !shares_an_output_name(projection) && !hides_a_read_column(projection) {
        return RowKeys::new();
    }
    let mut renamed = RowKeys::new();
    for (position, item) in projection.iter_mut().enumerate() {
        let alias = match item {
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                ..
            }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => continue,
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => alias,
        };
        if is_relation_row_key(alias) {
            continue;
        }
        let key = computed_row_key(position, alias);
        let old = std::mem::replace(alias, key.clone());
        renamed.push((old, key));
    }
    let key_of = |alias: &str| {
        renamed
            .iter()
            .find(|(old, _)| old == alias)
            .map(|(_, key)| key.clone())
    };
    let window_aliases: Vec<String> = windows.iter().map(|spec| spec.alias.clone()).collect();
    for spec in windows.iter_mut() {
        if let Some(key) = key_of(&spec.alias) {
            spec.alias = key;
        }
    }
    for sort in sort_keys.iter_mut() {
        if let SqlExpr::Column { table: None, name } = &mut sort.expr
            && window_aliases.contains(name)
            && let Some(key) = key_of(name)
        {
            *name = key;
        }
    }
    renamed
}

/// Whether an evaluated entry of `projection` shows the output name of
/// another entry. The row key of a relation's column is a name of its own.
fn shares_an_output_name(projection: &[Projection]) -> bool {
    let shown_name = |alias: &str| {
        if is_relation_row_key(alias) {
            alias.to_string()
        } else {
            computed_display_name(alias).into_owned()
        }
    };
    let shown: Vec<(String, bool)> = projection
        .iter()
        .filter_map(|entry| match entry {
            Projection::Column(qualified) => Some((
                qualified
                    .rsplit('.')
                    .next()
                    .unwrap_or(qualified.as_str())
                    .to_string(),
                false,
            )),
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                alias,
            } => Some((shown_name(alias), false)),
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => {
                Some((shown_name(alias), true))
            }
            Projection::Star | Projection::QualifiedStar(_) => None,
        })
        .collect();
    shown.iter().enumerate().any(|(index, (name, evaluated))| {
        *evaluated
            && shown
                .iter()
                .enumerate()
                .any(|(other, (other_name, _))| other != index && other_name == name)
    })
}

/// Whether the alias of an evaluated entry of `projection` names a column
/// that another entry reads.
fn hides_a_read_column(projection: &[Projection]) -> bool {
    projection.iter().enumerate().any(|(index, entry)| {
        let alias = match entry {
            Projection::Computed {
                expr: SqlExpr::Column { .. },
                ..
            }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => return false,
            Projection::Computed { alias, .. } | Projection::CpComputed { alias, .. } => alias,
        };
        projection.iter().enumerate().any(|(other, entry)| {
            other != index
                && match entry {
                    Projection::Computed { expr, .. } | Projection::CpComputed { expr, .. } => {
                        referenced_columns(expr)
                            .iter()
                            .any(|name| name.rsplit('.').next() == Some(alias.as_str()))
                    }
                    // A plain column that shares the alias shares the output
                    // name, and a star rekeys on its own.
                    Projection::Column(_) | Projection::Star | Projection::QualifiedStar(_) => {
                        false
                    }
                }
        })
    })
}

/// The renamed columns of a LATERAL inner SELECT list: each output name
/// with the source column it reads.
pub(super) fn lateral_renames(projection: &[Projection]) -> RowKeys {
    projection
        .iter()
        .filter_map(|p| match p {
            Projection::Computed {
                expr: SqlExpr::Column { name, .. },
                alias,
            } if alias != name => Some((alias.clone(), name.clone())),
            Projection::Computed { .. }
            | Projection::CpComputed { .. }
            | Projection::Column(_)
            | Projection::Star
            | Projection::QualifiedStar(_) => None,
        })
        .collect()
}

/// Rekey the evaluated entries of a LATERAL inner SELECT list, and return
/// each output name with the key its value reads.
///
/// The join reads every stored inner field, so an evaluated entry and a
/// stored column can share one name. Each evaluated entry therefore writes
/// under its own internal key, star or no star. A renamed column reads its
/// source column. An entry already keyed keeps its key.
pub(super) fn rekey_lateral_inner(projection: &mut [Projection]) -> RowKeys {
    let mut keys = lateral_renames(projection);
    for (position, item) in projection.iter_mut().enumerate() {
        let Projection::Computed { expr, alias } = item else {
            continue;
        };
        if matches!(expr, SqlExpr::Column { .. }) {
            continue;
        }
        let shown = computed_display_name(alias).into_owned();
        if shown != *alias {
            keys.push((shown, alias.clone()));
            continue;
        }
        let key = computed_row_key(position, alias);
        let old = std::mem::replace(alias, key.clone());
        keys.push((old, key));
    }
    keys
}

/// Whether `side` is the inner `Scan` of an equi-correlated LATERAL hash join.
///
/// Only that shape reads every stored field of `side` while exposing
/// `side`'s `projection` under LATERAL aliases (`rekey_lateral_inner` /
/// `lateral_inner_tail`). Subquery joins (`Semi`, `Anti*`, `Scalar*`) and
/// bounded, sorted, distinct, or windowed scans emit their own `projection`.
pub(in crate::control::planner) fn is_lateral_hash_inner(
    join_type: JoinType,
    side: &SqlPlan,
) -> bool {
    matches!(join_type, JoinType::Inner | JoinType::Left)
        && matches!(
            side,
            SqlPlan::Scan {
                alias: Some(_),
                projection,
                sort_keys,
                limit: None,
                offset: 0,
                distinct: false,
                window_functions,
                ..
            } if !projection.is_empty()
                && sort_keys.is_empty()
                && window_functions.is_empty()
        )
}

/// Whether `plan` emits a join's merged rows, which key each field
/// `qualifier.column`: a join, a LATERAL join, or a tail over one that keeps
/// every field.
pub(in crate::control::planner) fn is_merged_body(plan: &SqlPlan) -> bool {
    if let SqlPlan::Subquery {
        input, projection, ..
    } = plan
    {
        return projection.iter().all(|p| matches!(p, Projection::Star)) && is_merged_body(input);
    }
    matches!(
        plan,
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)
    )
}

#[cfg(test)]
#[path = "rekey_tests.rs"]
mod tests;
