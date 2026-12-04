// SPDX-License-Identifier: BUSL-1.1

//! The output columns of a projection that holds a `*`.
//!
//! Each function returns the lookup key and the display name of every output
//! column, in order. A named entry keeps its SELECT-list place. Each `*`
//! fills the place its span marks.

use std::borrow::Cow;
use std::collections::HashSet;

use super::super::schema::OutputSchema;
use super::super::types::ShapedRow;

/// The columns of a projection whose stars expand into closed relations.
///
/// Every announced column comes in order. After each star's span come the
/// row keys that star reaches and no column reads, in first-seen order. An
/// engine-added column stays visible that way: the audit triple of a
/// document version is one. A key of a join side the star does not reach
/// stays out. The strict `__*_ms` slots and every working key stay hidden.
pub(in crate::control::server::response_shape) fn expanded_star_columns(
    schema: &OutputSchema,
    rows: &[ShapedRow],
) -> (Vec<String>, Vec<String>) {
    // `project_row` reads a column under its lookup key, its bare name or
    // its display name, so a row key that matches any of them is covered.
    let mut covered: HashSet<Cow<'_, str>> = HashSet::new();
    for column in &schema.columns {
        let lookup = column.lookup_key.as_str();
        covered.insert(Cow::Borrowed(lookup));
        covered.insert(Cow::Borrowed(lookup.rsplit('.').next().unwrap_or(lookup)));
        if let Some((prefix, _)) = lookup.rsplit_once('.') {
            covered.insert(Cow::Owned(format!("{prefix}.{}", column.display_name)));
        }
        covered.insert(Cow::Borrowed(column.display_name.as_str()));
    }
    let mut lookup_keys = Vec::with_capacity(schema.columns.len());
    let mut display_names = Vec::with_capacity(schema.columns.len());
    for position in 0..=schema.columns.len() {
        for span in schema
            .star
            .spans
            .iter()
            .filter(|s| s.columns.end == position)
        {
            for row in rows {
                for key in row.keys() {
                    if !super::kernel::is_hidden_row_key(key)
                        && span.reach.reaches(key)
                        && !covered.contains(key.as_str())
                    {
                        covered.insert(Cow::Borrowed(key.as_str()));
                        lookup_keys.push(key.clone());
                        display_names.push(shown(span.reach.display_name(key)));
                    }
                }
            }
        }
        if let Some(column) = schema.columns.get(position) {
            lookup_keys.push(column.lookup_key.clone());
            display_names.push(column.display_name.clone());
        }
    }
    (lookup_keys, display_names)
}

/// The columns of a projection whose stars read their columns from the rows.
///
/// Each star lists the identity-first union of the row keys it reaches, as
/// a schemaless `SELECT *` does. A key a computed entry writes is not a
/// stored field, so no star lists it. A named entry keeps its place and
/// repeats a column a star also lists, as PostgreSQL does.
pub(super) fn row_star_columns(
    schema: &OutputSchema,
    rows: &[ShapedRow],
    identity: &str,
) -> (Vec<String>, Vec<String>) {
    let derived = super::kernel::derive_columns(rows, identity);
    let mut lookup_keys = Vec::with_capacity(schema.columns.len() + derived.len());
    let mut display_names = Vec::with_capacity(schema.columns.len() + derived.len());
    for position in 0..=schema.columns.len() {
        for span in schema
            .star
            .spans
            .iter()
            .filter(|s| s.columns.start == position)
        {
            for key in &derived {
                if span.reach.reaches(key) && !schema.star.computed_keys.contains(key) {
                    lookup_keys.push(key.clone());
                    display_names.push(shown(span.reach.display_name(key)));
                }
            }
        }
        let in_star = schema
            .star
            .spans
            .iter()
            .any(|s| s.columns.contains(&position));
        if let Some(column) = schema.columns.get(position).filter(|_| !in_star) {
            lookup_keys.push(column.lookup_key.clone());
            display_names.push(column.display_name.clone());
        }
    }
    (lookup_keys, display_names)
}

/// The column name a row key shows under. A nested body's computed entry
/// carries its value under an internal key, which shows as its alias.
fn shown(key: &str) -> String {
    crate::control::planner::computed_row_key::computed_display_name(key).into_owned()
}

#[cfg(test)]
mod tests {
    use nodedb_types::Value;

    use super::*;
    use crate::control::server::response_shape::schema::OutputColumn;
    use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};
    use crate::control::server::response_shape::types::DdlColType;

    fn row_of(keys: &[&str]) -> ShapedRow {
        let mut row = ShapedRow::new();
        for key in keys {
            row.insert((*key).to_string(), Value::Integer(1));
        }
        row
    }

    fn column(lookup: &str, display: &str) -> OutputColumn {
        OutputColumn {
            display_name: display.to_string(),
            lookup_key: lookup.to_string(),
            ty: DdlColType::Text,
        }
    }

    fn schema(columns: Vec<OutputColumn>, layout: StarLayout) -> OutputSchema {
        OutputSchema {
            columns,
            is_star: true,
            star: layout,
            ..OutputSchema::default()
        }
    }

    /// `SELECT r.* FROM l JOIN r`: the left side's keys stay out.
    #[test]
    fn a_qualified_join_star_appends_only_its_own_keys() {
        let schema = schema(
            vec![column("r.k", "k"), column("r.y", "y")],
            StarLayout {
                expanded: true,
                spans: vec![StarSpan {
                    columns: 0..2,
                    reach: StarReach::Sides(vec!["r".into()]),
                }],
                computed_keys: Vec::new(),
            },
        );
        let rows = vec![row_of(&["l.id", "l.x", "r.k", "r.y", "r._ts_system"])];

        let (lookup_keys, display_names) = expanded_star_columns(&schema, &rows);
        assert_eq!(lookup_keys, ["r.k", "r.y", "r._ts_system"]);
        assert_eq!(display_names, ["k", "y", "_ts_system"]);
    }

    /// An unannounced key follows its own star's span, before a later
    /// named column.
    #[test]
    fn an_expanded_star_appends_after_its_own_span() {
        let schema = schema(
            vec![column("id", "id"), column("b", "b"), column("b", "b")],
            StarLayout {
                expanded: true,
                spans: vec![StarSpan {
                    columns: 0..2,
                    reach: StarReach::WholeRow,
                }],
                computed_keys: Vec::new(),
            },
        );
        let rows = vec![
            row_of(&["__system_from_ms", "_ts_system", "b", "id"]),
            row_of(&["_ts_valid_from", "b"]),
        ];

        let (lookup_keys, display_names) = expanded_star_columns(&schema, &rows);
        assert_eq!(
            lookup_keys,
            ["id", "b", "_ts_system", "_ts_valid_from", "b"]
        );
        assert_eq!(display_names, lookup_keys);
    }

    /// `SELECT sku AS s, upper(sku) AS u, * FROM loose`: the named entries
    /// keep their place, and the star leaves out the computed key `u`.
    #[test]
    fn a_row_star_keeps_named_entries_in_place() {
        let schema = schema(
            vec![column("sku", "s"), column("u", "u"), column("sku", "sku")],
            StarLayout {
                expanded: false,
                spans: vec![StarSpan {
                    columns: 2..3,
                    reach: StarReach::WholeRow,
                }],
                computed_keys: vec!["u".into()],
            },
        );
        let rows = vec![row_of(&["alpha", "sku", "u", "zeta"])];

        let (lookup_keys, display_names) = row_star_columns(&schema, &rows, "sku");
        assert_eq!(lookup_keys, ["sku", "u", "sku", "alpha", "zeta"]);
        assert_eq!(display_names, ["s", "u", "sku", "alpha", "zeta"]);
    }

    /// A star that announces no column still lists the row's keys.
    #[test]
    fn a_row_star_with_an_empty_span_lists_the_row() {
        let schema = schema(
            vec![column("l.id", "id")],
            StarLayout {
                expanded: false,
                spans: vec![StarSpan {
                    columns: 1..1,
                    reach: StarReach::Sides(vec!["r".into()]),
                }],
                computed_keys: Vec::new(),
            },
        );
        let rows = vec![row_of(&["l.id", "r.k", "r.y"])];

        let (lookup_keys, display_names) = row_star_columns(&schema, &rows, "id");
        assert_eq!(lookup_keys, ["l.id", "r.k", "r.y"]);
        assert_eq!(display_names, ["id", "k", "y"]);
    }

    /// A qualified KV join side whose key column reads `a.key` also covers
    /// the injected declared PK alias `a.k`.
    #[test]
    fn a_qualified_kv_join_star_covers_declared_pk_alias() {
        let schema = schema(
            vec![column("a.key", "k"), column("a.v", "v")],
            StarLayout {
                expanded: true,
                spans: vec![StarSpan {
                    columns: 0..2,
                    reach: StarReach::Sides(vec!["a".into()]),
                }],
                computed_keys: Vec::new(),
            },
        );
        let rows = vec![row_of(&["a.key", "a.k", "a.v"])];

        let (lookup_keys, display_names) = expanded_star_columns(&schema, &rows);
        assert_eq!(lookup_keys, ["a.key", "a.v"]);
        assert_eq!(display_names, ["k", "v"]);
    }
}
