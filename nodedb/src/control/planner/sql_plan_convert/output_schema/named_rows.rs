// SPDX-License-Identifier: BUSL-1.1

//! The rows of a `WITH` or derived-table body, keyed by its output names.
//!
//! Beside a star, a body keeps the keys of its source. A join holds `t.id`,
//! a renamed column holds its source column, and a computed entry holds an
//! internal key. A query that reads the body by its output names finds none
//! of them.

use std::collections::HashSet;

use nodedb_query::expr::COMPUTED_KEY_MARK;
use nodedb_sql::types::{LateralLoopPlan, LateralTopKPlan, Projection, SqlExpr, SqlPlan};

use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::star_layout::StarReach;

/// Whether `body` selects a star, or passes on the rows of a join that does.
pub(in crate::control::planner::sql_plan_convert) fn selects_star(body: &SqlPlan) -> bool {
    let (projection, input) = match body {
        SqlPlan::Scan { projection, .. } | SqlPlan::Join { projection, .. } => (projection, None),
        SqlPlan::RangeScan(plan) => (&plan.projection, None),
        SqlPlan::LateralTopK(LateralTopKPlan { projection, .. })
        | SqlPlan::LateralLoop(LateralLoopPlan { projection, .. }) => (projection, None),
        SqlPlan::Subquery {
            projection, input, ..
        } => (projection, Some(input)),
        _ => return false,
    };
    projection
        .iter()
        .any(|item| matches!(item, Projection::Star | Projection::QualifiedStar(_)))
        || nodedb_sql::planner::select::side_star_body(body).is_some()
        || projection.is_empty() && input.is_none_or(|input| selects_star(input))
}

/// `body` under a tail that emits each column of `schema` by its output name,
/// with the schema of those rows.
///
/// The pair is returned as it is when every column already has its name, when
/// two columns share one, or when the star reaches columns no catalog lists.
pub(super) fn named_rows(body: SqlPlan, schema: OutputSchema) -> (SqlPlan, OutputSchema) {
    if !schema.is_star || !schema.star.expanded {
        return (body, schema);
    }
    let starred = |index: usize| schema.star.spans.iter().any(|s| s.columns.contains(&index));
    let mut names = HashSet::with_capacity(schema.columns.len());
    let mut renames = false;
    let mut entries = Vec::with_capacity(schema.columns.len());
    for (index, column) in schema.columns.iter().enumerate() {
        let (name, key) = (&column.display_name, &column.lookup_key);
        if !names.insert(name.as_str()) {
            return (body, schema);
        }
        let source = if key.starts_with(COMPUTED_KEY_MARK) {
            (None, key.as_str())
        } else if let Some((side, field)) = key.split_once('.') {
            (Some(side.to_string()), field)
        } else if key == name || starred(index) {
            // A KV star reads the stored key bytes under another field. The
            // row holds the typed key under its own name too.
            entries.push(Projection::Column(name.clone()));
            continue;
        } else {
            (None, key.as_str())
        };
        renames = true;
        entries.push(Projection::Computed {
            expr: SqlExpr::Column {
                table: source.0,
                name: source.1.to_string(),
            },
            alias: name.clone(),
        });
    }
    if !renames {
        return (body, schema);
    }
    let mut schema = schema;
    for column in &mut schema.columns {
        column.lookup_key.clone_from(&column.display_name);
    }
    schema.star.computed_keys.clear();
    for span in &mut schema.star.spans {
        // The tail lists every column, so the star reaches no other row key.
        span.reach = StarReach::Sides(Vec::new());
        span.sides.clear();
    }
    let tail = SqlPlan::Subquery {
        input: Box::new(body),
        filters: Vec::new(),
        projection: entries,
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    };
    (tail, schema)
}
