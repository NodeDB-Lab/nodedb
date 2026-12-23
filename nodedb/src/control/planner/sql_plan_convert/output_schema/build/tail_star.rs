// SPDX-License-Identifier: BUSL-1.1

//! The schema of a tail that projects over its body's rows.

use std::collections::HashMap;

use nodedb_sql::types::query::Projection;

use crate::control::planner::sql_plan_convert::output_schema_types::ColumnTypes;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::star_layout::StarReach;

use super::super::columns::{StarSide, schema_from_star_sides};

/// The schema of a tail's `projection` over a body whose schema is `body`.
///
/// The tail names a body column by its output name or by the key the body
/// emits it under. A name announced twice keeps its first type.
///
/// A star over the body takes the body's column order. That order is
/// complete unless the body announces no column or its own star reads them
/// from the rows. When the body is one star, the tail's star reaches the row
/// keys the body's star reaches and leads with the body's identity. A LATERAL
/// body's star reaches the inner SELECT list alone, never a key the inner
/// read keeps to match the outer row. A semi join's star reaches its left
/// relation's keys and shows their bare names.
pub(super) fn tail_schema(projection: &[Projection], body: OutputSchema) -> OutputSchema {
    let mut types = HashMap::new();
    for column in &body.columns {
        types
            .entry(column.display_name.clone())
            .or_insert(column.ty);
        types.entry(column.lookup_key.clone()).or_insert(column.ty);
    }
    let strict = body.columns.iter().any(|c| {
        c.lookup_key != c.display_name && c.lookup_key.ends_with(&format!(".{}", c.display_name))
    });
    let closed = !body.columns.is_empty() && (!body.is_star || body.star.expanded);
    let body_star = whole_star_reach(&body);
    let declared_key = body.declared_key.clone();
    let side = StarSide::single(body.columns, closed);
    let mut schema = schema_from_star_sides(
        projection,
        ColumnTypes::new(&types, strict),
        std::slice::from_ref(&side),
        false,
    );
    if let Some(reach) = body_star {
        for span in &mut schema.star.spans {
            if span.reach == StarReach::WholeRow {
                span.reach = reach.clone();
            }
        }
        schema.declared_key = declared_key;
    }
    schema
}

/// The reach of `body`'s star, when `body` is one star over all its columns.
fn whole_star_reach(body: &OutputSchema) -> Option<StarReach> {
    if !body.is_star {
        return None;
    }
    match body.star.spans.as_slice() {
        [span] if span.columns == (0..body.columns.len()) => Some(span.reach.clone()),
        _ => None,
    }
}
