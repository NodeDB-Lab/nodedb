// SPDX-License-Identifier: Apache-2.0

//! A CTE or derived-table body whose rows hold a column under another key
//! than its output name.
//!
//! Beside a star, a body keeps the row keys of its source: a join holds
//! `t.id`, and a renamed column its source column. The outer query reads the
//! output names, in its own star and in its expressions alike. So such a body
//! runs as if its alias listed those names: `(SELECT *, n + 1 AS m FROM t) q`
//! runs as `q(id, n, m)`. Each level of a nested body does the same.

use std::collections::HashSet;

use super::column_list_rename::emitted_names;
use super::derived_output::{is_star, output_name};
use crate::types::*;

/// The output names `body` takes when its alias lists none.
///
/// A body takes them when its rows hold a column under another key: beside a
/// star, and for an entry with no alias, which is keyed by its own text.
/// `None` for a body whose rows already hold each column by its name, for one
/// that gives two columns one name, and for one whose star reaches columns
/// that `output` does not list.
pub(super) fn own_names(body: &SqlPlan, output: &[ColumnInfo], open: bool) -> Option<Vec<String>> {
    if open || output.is_empty() || body.carries_search_cells() {
        return None;
    }
    let keyed_otherwise = || {
        emitted_names(body).is_some_and(|emitted| {
            emitted.len() == output.len()
                && emitted.iter().zip(output).any(|(key, c)| *key != c.name)
        })
    };
    if !keeps_source_keys(body) && !keyed_otherwise() {
        return None;
    }
    let mut seen = HashSet::with_capacity(output.len());
    output
        .iter()
        .map(|column| {
            seen.insert(column.name.as_str())
                .then(|| column.name.clone())
        })
        .collect()
}

/// Whether `body` selects a star, beside another entry or over joined rows.
pub(super) fn keeps_source_keys(body: &SqlPlan) -> bool {
    match body {
        SqlPlan::Cte(CtePlan { outer, .. }) => keeps_source_keys(outer),
        SqlPlan::Subquery {
            input, projection, ..
        } if projection.is_empty() => keeps_source_keys(input),
        SqlPlan::Subquery {
            input, projection, ..
        } => projection.iter().any(is_star) && (projection.len() > 1 || holds_joined_rows(input)),
        SqlPlan::Join { projection, .. }
        | SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) => {
            projection.is_empty() || projection.iter().any(is_star)
        }
        _ => entries(body).is_some_and(|items| items.len() > 1 && items.iter().any(is_star)),
    }
}

fn holds_joined_rows(plan: &SqlPlan) -> bool {
    match plan {
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_) => true,
        SqlPlan::Subquery {
            input, projection, ..
        } => projection.iter().all(is_star) && holds_joined_rows(input),
        _ => false,
    }
}

/// The value of output column `name` in the rows of `body`.
///
/// Beside a whole-row star, and in a join that evaluates no entry, a renamed
/// column writes nothing: its value is in the source column. Every other
/// column is read by its name.
pub(super) fn source_of(body: &SqlPlan, name: &str) -> SqlExpr {
    let by_name = || SqlExpr::Column {
        table: None,
        name: name.to_string(),
    };
    let Some(items) = entries(body) else {
        return by_name();
    };
    let joined = matches!(
        body,
        SqlPlan::Join { .. } | SqlPlan::LateralTopK(_) | SqlPlan::LateralLoop(_)
    );
    let unwritten = items.iter().any(|item| matches!(item, Projection::Star))
        || joined && items.iter().any(is_star);
    items
        .iter()
        .filter(|_| unwritten)
        .find(|item| output_name(item) == Some(name))
        .and_then(|item| match item {
            Projection::Computed {
                expr: expr @ SqlExpr::Column { .. },
                ..
            } => Some(expr.clone()),
            _ => None,
        })
        .unwrap_or_else(by_name)
}

/// The SELECT list whose rows `body` returns.
fn entries(body: &SqlPlan) -> Option<Vec<Projection>> {
    match body {
        SqlPlan::Cte(CtePlan { outer, .. }) => entries(outer),
        SqlPlan::Subquery {
            input, projection, ..
        } if projection.is_empty() => entries(input),
        _ => super::post_process::body_projection_mut(&mut body.clone()).cloned(),
    }
}
