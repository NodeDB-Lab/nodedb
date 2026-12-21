use super::*;

#[test]
fn json_rows_coerce_text_cells_to_the_declared_number_type() {
    let row = |a: &str, b: &str, c: &str| {
        serde_json::Map::from_iter([
            ("n".to_string(), serde_json::Value::String(a.to_string())),
            ("f".to_string(), serde_json::Value::String(b.to_string())),
            ("t".to_string(), serde_json::Value::String(c.to_string())),
        ])
    };
    let shaped = ShapedRows::from_json_rows(
        vec!["n".into(), "f".into(), "t".into()],
        vec![DdlColType::Int8, DdlColType::Float8, DdlColType::Text],
        vec![row("42", "1.5", "7"), row("x", "y", "z")],
    );
    assert_eq!(shaped.rows[0]["n"], Value::Integer(42));
    assert_eq!(shaped.rows[0]["f"], Value::Float(1.5));
    assert_eq!(shaped.rows[0]["t"], Value::String("7".to_string()));
    // A cell that is no number stays text, and the encoder names it.
    assert_eq!(shaped.rows[1]["n"], Value::String("x".to_string()));
    assert_eq!(shaped.rows[1]["f"], Value::String("y".to_string()));
}

fn shaped(columns: &[&str], rows: &[&[(&str, &str)]]) -> ShapedRows {
    ShapedRows {
        columns: columns.iter().map(|c| (*c).to_string()).collect(),
        column_types: ShapedRows::text_types(columns.len()),
        rows: rows
            .iter()
            .map(|row| {
                row.iter()
                    .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
                    .collect()
            })
            .collect(),
        notice: None,
    }
}

/// A column only a later contributor carries must survive the fold — a key
/// absent from `columns` is never read by `cell_keys()`.
#[test]
fn append_unions_a_column_only_a_later_row_carries() {
    let mut merged = shaped(&["id", "name"], &[&[("id", "r1"), ("name", "a")]]);
    merged.append(shaped(
        &["id", "name", "extra"],
        &[&[("id", "r2"), ("name", "b"), ("extra", "x")]],
    ));

    assert_eq!(merged.columns, vec!["id", "name", "extra"]);
    assert_eq!(
        merged.column_types.len(),
        merged.columns.len(),
        "column types must stay parallel to columns"
    );

    let keys = merged.cell_keys();
    assert_eq!(keys, vec!["id", "name", "extra"]);
    assert_eq!(
        merged.rows[1].get(keys[2].as_str()),
        Some(&Value::String("x".to_string())),
        "the later row's extra value must be readable through the merged keys"
    );
    assert!(
        !merged.rows[0].contains_key(keys[2].as_str()),
        "the row that lacks the column encodes as NULL, not a shifted cell"
    );
}

/// The first contributor's columns keep their positions and newly-seen
/// columns are appended in first-seen order, so a positional client never
/// sees a column move between rows.
#[test]
fn append_keeps_the_first_contributors_column_order_and_appends_the_rest() {
    let mut merged = shaped(&["b", "a"], &[&[("b", "1"), ("a", "2")]]);
    merged.append(shaped(&["a", "z"], &[&[("a", "3"), ("z", "4")]]));
    merged.append(shaped(&["y", "b"], &[&[("y", "5"), ("b", "6")]]));

    assert_eq!(
        merged.columns,
        vec!["b", "a", "z", "y"],
        "first contributor's positions are fixed; later columns append in \
         first-seen order"
    );
    assert_eq!(merged.rows.len(), 3);
}

/// A contributor with no columns at all — a task whose rows were entirely
/// removed by a read policy, which shapes as `RETURNING *` with an empty
/// column list — must not fix an empty shape for the statement.
#[test]
fn append_adopts_the_shape_of_the_first_contributor_that_has_columns() {
    let mut merged = shaped(&[], &[]);
    merged.append(shaped(&["id"], &[&[("id", "r1")]]));

    assert_eq!(merged.columns, vec!["id"]);
    assert_eq!(merged.rows.len(), 1);
}

/// Every JSON cell kind lands as the matching typed cell; a JSON string
/// stays a string and is never parsed into an instant or a number.
#[test]
fn from_json_rows_maps_each_json_kind_to_the_matching_value() {
    let row = match serde_json::json!({
        "n": 7,
        "f": 1.5,
        "s": "2020-03-05T10:00:00.000000Z",
        "z": null,
        "b": true,
        "a": [1, "x"],
        "o": {"k": false},
    }) {
        serde_json::Value::Object(map) => map,
        other => panic!("fixture must be an object, got {other}"),
    };
    let columns: Vec<String> = ["n", "f", "s", "z", "b", "a", "o"]
        .iter()
        .map(|c| (*c).to_string())
        .collect();
    let shaped = ShapedRows::from_json_rows(
        columns.clone(),
        ShapedRows::text_types(columns.len()),
        vec![row],
    );

    let cells = &shaped.rows[0];
    assert_eq!(cells["n"], Value::Integer(7));
    assert_eq!(cells["f"], Value::Float(1.5));
    assert_eq!(
        cells["s"],
        Value::String("2020-03-05T10:00:00.000000Z".to_string())
    );
    assert_eq!(cells["z"], Value::Null);
    assert_eq!(cells["b"], Value::Bool(true));
    assert_eq!(
        cells["a"],
        Value::Array(vec![Value::Integer(1), Value::String("x".to_string())])
    );
    assert_eq!(
        cells["o"],
        Value::Object(std::collections::HashMap::from([(
            "k".to_string(),
            Value::Bool(false)
        )]))
    );
    assert!(shaped.notice.is_none());
}
