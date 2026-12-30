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
    typed_column(lookup, display, DdlColType::Text)
}

fn typed_column(lookup: &str, display: &str, ty: DdlColType) -> OutputColumn {
    OutputColumn {
        display_name: display.to_string(),
        lookup_key: lookup.to_string(),
        ty,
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
        vec![
            typed_column("r.k", "k", DdlColType::Int4),
            typed_column("r.y", "y", DdlColType::Bool),
        ],
        StarLayout {
            expanded: true,
            spans: vec![StarSpan {
                columns: 0..2,
                reach: StarReach::Sides(vec!["r".into()]),
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
    );
    let rows = vec![row_of(&["l.id", "l.x", "r.k", "r.y", "r._ts_system"])];

    let cols = expanded_star_columns(&schema, &rows);
    assert_eq!(cols.lookup_keys, ["r.k", "r.y", "r._ts_system"]);
    assert_eq!(cols.display_names, ["k", "y", "_ts_system"]);
    assert_eq!(
        cols.column_types,
        [DdlColType::Int4, DdlColType::Bool, DdlColType::Text]
    );
}

/// An unannounced key follows its own star's span, before a later
/// named column.
#[test]
fn an_expanded_star_appends_after_its_own_span() {
    let schema = schema(
        vec![
            typed_column("id", "id", DdlColType::Int4),
            typed_column("b", "b", DdlColType::Bool),
            typed_column("b", "b", DdlColType::Bool),
        ],
        StarLayout {
            expanded: true,
            spans: vec![StarSpan {
                columns: 0..2,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
    );
    let rows = vec![
        row_of(&["__system_from_ms", "_ts_system", "b", "id"]),
        row_of(&["_ts_valid_from", "b"]),
    ];

    let cols = expanded_star_columns(&schema, &rows);
    assert_eq!(
        cols.lookup_keys,
        ["id", "b", "_ts_system", "_ts_valid_from", "b"]
    );
    assert_eq!(cols.display_names, cols.lookup_keys);
    assert_eq!(
        cols.column_types,
        [
            DdlColType::Int4,
            DdlColType::Bool,
            DdlColType::Text,
            DdlColType::Text,
            DdlColType::Bool,
        ]
    );
}

/// `SELECT sku AS s, upper(sku) AS u, * FROM loose`: the named entries
/// keep their place, and the star leaves out the computed key `u`.
#[test]
fn a_row_star_keeps_named_entries_in_place() {
    let schema = schema(
        vec![
            typed_column("sku", "s", DdlColType::Text),
            typed_column("u", "u", DdlColType::Text),
            typed_column("sku", "sku", DdlColType::Text),
            typed_column("zeta", "zeta", DdlColType::Int4),
        ],
        StarLayout {
            expanded: false,
            spans: vec![StarSpan {
                columns: 2..4,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: vec!["u".into()],
        },
    );
    let rows = vec![row_of(&["alpha", "sku", "u", "zeta"])];

    let cols = row_star_columns(&schema, &rows, "sku");
    assert_eq!(cols.lookup_keys, ["sku", "u", "sku", "alpha", "zeta"]);
    assert_eq!(cols.display_names, ["s", "u", "sku", "alpha", "zeta"]);
    assert_eq!(
        cols.column_types,
        [
            DdlColType::Text,
            DdlColType::Text,
            DdlColType::Text,
            DdlColType::Text,
            DdlColType::Int4,
        ]
    );
}

/// A star that announces no column still lists the row's keys.
#[test]
fn a_row_star_with_an_empty_span_lists_the_row() {
    let schema = schema(
        vec![typed_column("l.id", "id", DdlColType::Int8)],
        StarLayout {
            expanded: false,
            spans: vec![StarSpan {
                columns: 1..1,
                reach: StarReach::Sides(vec!["r".into()]),
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
    );
    let rows = vec![row_of(&["l.id", "r.k", "r.y"])];

    let cols = row_star_columns(&schema, &rows, "id");
    assert_eq!(cols.lookup_keys, ["l.id", "r.k", "r.y"]);
    assert_eq!(cols.display_names, ["id", "k", "y"]);
    assert_eq!(
        cols.column_types,
        [DdlColType::Int8, DdlColType::Text, DdlColType::Text]
    );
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
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
    );
    let rows = vec![row_of(&["a.key", "a.k", "a.v"])];

    let cols = expanded_star_columns(&schema, &rows);
    assert_eq!(cols.lookup_keys, ["a.key", "a.v"]);
    assert_eq!(cols.display_names, ["k", "v"]);
    assert_eq!(cols.column_types, [DdlColType::Text, DdlColType::Text]);
}

/// An open join side beside a closed join side keeps the open side's identity
/// first and the closed side's columns in declared order, even when the closed
/// side has no matching row (LEFT JOIN).
#[test]
fn a_mixed_open_and_closed_join_star_preserves_closed_declared_order() {
    use crate::control::server::response_shape::star_layout::StarSpanSide;

    let schema = schema(
        vec![
            typed_column("t.id", "id", DdlColType::Text),
            typed_column("r.id", "id", DdlColType::Text),
            typed_column("r.g", "g", DdlColType::Text),
            typed_column("r.name", "name", DdlColType::Text),
        ],
        StarLayout {
            expanded: false,
            spans: vec![StarSpan {
                columns: 0..4,
                reach: StarReach::Sides(vec!["t".into(), "r".into()]),
                sides: vec![
                    StarSpanSide {
                        qualifier: Some("t".into()),
                        columns: 0..1,
                        closed: false,
                        unlisted_keys: true,
                        identity_key: Some("t.id".into()),
                    },
                    StarSpanSide {
                        qualifier: Some("r".into()),
                        columns: 1..4,
                        closed: true,
                        unlisted_keys: true,
                        identity_key: None,
                    },
                ],
            }],
            computed_keys: Vec::new(),
        },
    );

    let matched = vec![row_of(&["r.g", "r.id", "r.name", "t.g", "t.id", "t.s"])];
    let cols = row_star_columns(&schema, &matched, "id");
    assert_eq!(
        cols.lookup_keys,
        ["t.id", "t.g", "t.s", "r.id", "r.g", "r.name"]
    );
    assert_eq!(cols.display_names, ["id", "g", "s", "id", "g", "name"]);

    let unmatched = vec![row_of(&["t.g", "t.id", "t.s"])];
    let left_cols = row_star_columns(&schema, &unmatched, "id");
    assert_eq!(
        left_cols.lookup_keys,
        ["t.id", "t.g", "t.s", "r.id", "r.g", "r.name"]
    );
    assert_eq!(left_cols.display_names, ["id", "g", "s", "id", "g", "name"]);
}
