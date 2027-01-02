// SPDX-License-Identifier: BUSL-1.1

//! The schema of a tail that projects over its body's rows.

use std::collections::HashMap;

use nodedb_sql::types::query::Projection;

use crate::control::planner::sql_plan_convert::output_schema_types::ColumnTypes;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::response_shape::star_layout::{StarReach, StarSpanSide};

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
///
/// `merged` holds when the body emits a join's merged rows, which key each
/// field `qualifier.column`. A qualified star then takes the columns and the
/// row keys of its own relation.
pub(super) fn tail_schema(
    projection: &[Projection],
    body: OutputSchema,
    merged: bool,
) -> OutputSchema {
    // A body that is rewritten once holds `t.* AS *` for its side star, and a
    // CTE read by a join passes here a second time.
    let projection = &*nodedb_sql::planner::select::with_side_stars(projection);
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
    let sides = if merged && let Some(span_sides) = whole_star_sides(&body) {
        span_sides
            .iter()
            .map(|side| StarSide {
                names: side.qualifier.iter().cloned().collect(),
                qualifier: side.qualifier.clone(),
                unlisted_keys: side.unlisted_keys,
                columns: body.columns[side.columns.clone()].to_vec(),
                closed: side.closed,
            })
            .collect()
    } else if merged && projection.iter().any(is_qualified_star) {
        relation_sides(projection, &body, closed)
    } else {
        let mut side = StarSide::single(body.columns, closed);
        if closed && body_star.is_none() {
            side.unlisted_keys = false;
        }
        vec![side]
    };
    let mut schema =
        schema_from_star_sides(projection, ColumnTypes::new(&types, strict), &sides, false);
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

fn is_qualified_star(entry: &Projection) -> bool {
    matches!(entry, Projection::QualifiedStar(_))
}

/// One side per relation of a body that emits merged rows, in body order.
///
/// A relation is a qualifier of the body's row keys or of a star of
/// `projection`. A relation the body announces no column of is open. A side
/// reaches the row keys the body announces no column for only when a star of
/// the body reaches them. The last side holds the body's columns that carry
/// no qualifier, which `*` alone reaches.
fn relation_sides(projection: &[Projection], body: &OutputSchema, closed: bool) -> Vec<StarSide> {
    let mut qualifiers: Vec<&str> = Vec::new();
    let named = body
        .columns
        .iter()
        .filter_map(|c| c.lookup_key.split_once('.').map(|(qualifier, _)| qualifier))
        .chain(projection.iter().filter_map(|entry| match entry {
            Projection::QualifiedStar(qualifier) => Some(qualifier.as_str()),
            Projection::Star
            | Projection::Column(_)
            | Projection::Computed { .. }
            | Projection::CpComputed { .. } => None,
        }));
    for qualifier in named {
        if !qualifiers.contains(&qualifier) {
            qualifiers.push(qualifier);
        }
    }
    let mut sides: Vec<StarSide> = qualifiers
        .into_iter()
        .map(|qualifier| {
            let columns: Vec<_> = body
                .columns
                .iter()
                .filter(|c| c.lookup_key.split_once('.').map(|(q, _)| q) == Some(qualifier))
                .cloned()
                .collect();
            let reached = body.star.spans.iter().any(|span| match &span.reach {
                StarReach::WholeRow => true,
                StarReach::Sides(sides) => sides.iter().any(|side| side == qualifier),
            });
            StarSide {
                names: vec![qualifier.to_string()],
                qualifier: Some(qualifier.to_string()),
                unlisted_keys: reached || columns.is_empty(),
                closed: closed && !columns.is_empty(),
                columns,
            }
        })
        .collect();
    let unqualified: Vec<_> = body
        .columns
        .iter()
        .filter(|c| !c.lookup_key.contains('.'))
        .cloned()
        .collect();
    if !unqualified.is_empty() {
        // No star names an empty qualifier.
        sides.push(StarSide {
            names: vec![String::new()],
            ..StarSide::single(unqualified, closed)
        });
    }
    sides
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

/// The per-side layout of `body`'s star when `body` is one star over all its
/// columns and carries per-side metadata.
fn whole_star_sides(body: &OutputSchema) -> Option<&[StarSpanSide]> {
    if !body.is_star {
        return None;
    }
    match body.star.spans.as_slice() {
        [span] if span.columns == (0..body.columns.len()) && !span.sides.is_empty() => {
            Some(span.sides.as_slice())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::response_shape::schema::OutputColumn;
    use crate::control::server::response_shape::types::DdlColType;

    fn column(qualifier: &str, name: &str) -> OutputColumn {
        OutputColumn {
            display_name: name.into(),
            lookup_key: format!("{qualifier}.{name}"),
            ty: DdlColType::Text,
        }
    }

    fn side(name: &str, columns: &[&str]) -> StarSide {
        StarSide {
            names: vec![name.into()],
            qualifier: Some(name.into()),
            unlisted_keys: true,
            columns: columns.iter().map(|c| column(name, c)).collect(),
            closed: true,
        }
    }

    fn tail(body_sides: &[StarSide]) -> OutputSchema {
        let types = HashMap::new();
        let body = schema_from_star_sides(
            &[Projection::Star],
            ColumnTypes::single(&types),
            body_sides,
            false,
        );
        let list = [
            Projection::QualifiedStar("o".into()),
            Projection::Column("l.v".into()),
        ];
        tail_schema(&list, body, true)
    }

    /// `o.*` over closed merged rows lists the columns of `o` alone. One side
    /// for the whole body lists `id, k, v, v`.
    #[test]
    fn a_qualified_star_over_closed_merged_rows_lists_its_own_relation() {
        let schema = tail(&[side("o", &["id", "k"]), side("l", &["v"])]);
        let keys: Vec<&str> = schema
            .columns
            .iter()
            .map(|c| c.lookup_key.as_str())
            .collect();
        assert_eq!(keys, ["o.id", "o.k", "l.v"]);
        assert!(schema.star.expanded, "{schema:?}");
    }

    /// `o.*` over open merged rows reads the keys of `o` alone. A whole-row
    /// reach lists `l.v` a second time.
    #[test]
    fn a_qualified_star_over_open_merged_rows_reads_its_own_keys() {
        let schema = tail(&[]);
        assert!(!schema.star.expanded, "{schema:?}");
        assert_eq!(
            schema.star.spans[0].reach,
            StarReach::Sides(vec!["o".into()])
        );
        assert_eq!(schema.columns.len(), 1);
    }

    /// A star over a body whose SELECT list names its columns keeps that order
    /// and reaches no unlisted row key (such as an unprojected vector column).
    #[test]
    fn a_star_over_a_projected_body_reaches_no_unlisted_keys() {
        let body = OutputSchema {
            columns: vec![
                OutputColumn {
                    display_name: "id".into(),
                    lookup_key: "id".into(),
                    ty: DdlColType::Text,
                },
                OutputColumn {
                    display_name: "s".into(),
                    lookup_key: "s".into(),
                    ty: DdlColType::Text,
                },
            ],
            ..OutputSchema::default()
        };
        let list = [
            Projection::QualifiedStar("t".into()),
            Projection::Computed {
                expr: nodedb_sql::types_expr::SqlExpr::Wildcard,
                alias: "u".into(),
            },
        ];
        let schema = tail_schema(&list, body, false);
        let names: Vec<&str> = schema
            .columns
            .iter()
            .map(|c| c.display_name.as_str())
            .collect();
        assert_eq!(names, ["id", "s", "u"]);
        assert!(schema.star.expanded, "{schema:?}");
        assert_eq!(schema.star.spans[0].reach, StarReach::Sides(Vec::new()));
    }

    /// A tail selecting `r.*` over a mixed open+closed join body keeps `r`
    /// closed and expanded in declared order; `SELECT *` keeps per-side layout.
    #[test]
    fn a_tail_over_mixed_open_and_closed_join_keeps_closed_side_expanded() {
        let open_t = StarSide {
            names: vec!["t".into()],
            qualifier: Some("t".into()),
            unlisted_keys: true,
            columns: vec![column("t", "id")],
            closed: false,
        };
        let closed_r = side("r", &["id", "g", "name"]);
        let types = HashMap::new();
        let body = schema_from_star_sides(
            &[Projection::Star],
            ColumnTypes::single(&types),
            &[open_t, closed_r],
            false,
        );
        assert!(!body.star.expanded);

        let r_only = tail_schema(&[Projection::QualifiedStar("r".into())], body.clone(), true);
        assert!(r_only.star.expanded, "{r_only:?}");
        let r_keys: Vec<&str> = r_only
            .columns
            .iter()
            .map(|c| c.lookup_key.as_str())
            .collect();
        assert_eq!(r_keys, ["r.id", "r.g", "r.name"]);

        let star = tail_schema(&[Projection::Star], body, true);
        assert!(!star.star.expanded);
        assert_eq!(star.star.spans[0].sides.len(), 2);
        assert!(!star.star.spans[0].sides[0].closed);
        assert!(star.star.spans[0].sides[1].closed);
    }
}
