use super::*;
use crate::control::server::response_shape::cell::value_to_wire_json;
use crate::control::server::response_shape::schema::OutputColumn;
use crate::control::server::shared::session::{conn_scope, statement_notice};
use crate::data::executor::response_codec::{IngestRejection, RejectingRowsPayload, RowsPayload};

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

/// A timeseries ingest whose install rejected rows answers them beside
/// its row set. The shaper keeps the rows and raises the rejected-lines
/// notice. A plain row set raises none.
#[tokio::test]
async fn rows_an_ingest_rejected_raise_the_rejected_lines_notice() {
    conn_scope::scoped(async {
        let rejecting = zerompk::to_msgpack_vec(&RejectingRowsPayload {
            columns: vec!["value".into()],
            rows: vec![vec![NativeCell(Value::Float(1.5))]],
            rejected: IngestRejection {
                collection: "metrics".into(),
                lines: 2,
            },
        })
        .expect("encode rejecting payload");
        let shaped = shape_returning_rows(
            &rejecting,
            None,
            None,
            None,
            nodedb_crs::CustomCrsSet::empty(),
        )
        .expect("shape");
        assert_eq!(shaped.rows.len(), 1);
        let notices = statement_notice::take();
        assert_eq!(notices.len(), 1);
        assert!(
            notices[0].contains("2 line(s)") && notices[0].contains("metrics"),
            "{notices:?}"
        );

        let plain = payload(&["id"], &[&[Some("a")]]);
        shape_returning_rows(&plain, None, None, None, nodedb_crs::CustomCrsSet::empty())
            .expect("shape");
        assert!(statement_notice::take().is_empty());
    })
    .await;
}

fn typed_payload(columns: &[&str], rows: Vec<Vec<Value>>) -> Vec<u8> {
    let rp = RowsPayload {
        columns: columns.iter().map(|c| (*c).to_string()).collect(),
        rows: rows
            .into_iter()
            .map(|row| row.into_iter().map(NativeCell).collect())
            .collect(),
    };
    zerompk::to_msgpack_vec(&rp).expect("encode RowsPayload")
}

/// Text cells, the form a schemaless row's string fields arrive in;
/// `None` is SQL NULL.
fn payload(columns: &[&str], rows: &[&[Option<&str>]]) -> Vec<u8> {
    typed_payload(
        columns,
        rows.iter()
            .map(|row| {
                row.iter()
                    .map(|cell| match cell {
                        Some(text) => Value::String((*text).to_string()),
                        None => Value::Null,
                    })
                    .collect()
            })
            .collect(),
    )
}

fn announced(columns: &[(&str, DdlColType)]) -> OutputSchema {
    OutputSchema {
        columns: columns
            .iter()
            .map(|(name, ty)| OutputColumn {
                display_name: (*name).to_string(),
                lookup_key: (*name).to_string(),
                ty: *ty,
            })
            .collect(),
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    }
}

/// Nothing announced: the payload's own column list stands, which is what
/// the simple-query protocol needs — it sends the RowDescription built
/// from this same `ShapedRows`.
#[test]
fn without_a_projection_the_payload_columns_stand() {
    let bytes = payload(
        &["id", "name", "score"],
        &[&[Some("a"), Some("x"), Some("1")]],
    );
    let shaped = shape_returning_rows(&bytes, None, None, None, nodedb_crs::CustomCrsSet::empty())
        .expect("shape");
    assert_eq!(shaped.columns, ["id", "name", "score"]);
    assert_eq!(shaped.rows.len(), 1);
}

/// A row carrying a field nobody announced must not widen the result: the
/// extended-query client already holds a RowDescription without it.
#[test]
fn an_undeclared_row_field_is_not_shipped() {
    let bytes = payload(
        &["id", "name", "extra"],
        &[&[Some("a"), Some("x"), Some("surprise")]],
    );
    let schema = announced(&[("id", DdlColType::Text), ("name", DdlColType::Text)]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.columns, ["id", "name"]);
    assert_eq!(shaped.column_types.len(), shaped.columns.len());
    let keys = shaped.cell_keys();
    assert_eq!(shaped.rows[0].len(), keys.len(), "one cell per column");
    assert_eq!(shaped.rows[0]["id"], text("a"));
    assert_eq!(shaped.rows[0]["name"], text("x"));
}

/// An announced column the row does not carry is SQL NULL, in its
/// announced position — never a shifted neighbour.
#[test]
fn a_missing_announced_column_is_null_in_place() {
    let bytes = payload(&["id", "score"], &[&[Some("a"), Some("7")]]);
    let schema = announced(&[
        ("id", DdlColType::Text),
        ("name", DdlColType::Text),
        ("score", DdlColType::Int8),
    ]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.columns, ["id", "name", "score"]);
    assert_eq!(shaped.rows[0]["id"], text("a"));
    assert_eq!(shaped.rows[0]["name"], Value::Null);
    assert_eq!(shaped.rows[0]["score"], Value::Integer(7));
}

/// Cells are re-read as the announced type so a binary-format request is
/// encoded from a real scalar rather than from the digits of its text.
#[test]
fn cells_are_retyped_to_the_announced_column_type() {
    let bytes = payload(
        &["i", "f", "b", "s"],
        &[&[Some("42"), Some("1.5"), Some("t"), Some("42")]],
    );
    let schema = announced(&[
        ("i", DdlColType::Int8),
        ("f", DdlColType::Float8),
        ("b", DdlColType::Bool),
        ("s", DdlColType::Text),
    ]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.rows[0]["i"], Value::Integer(42));
    assert_eq!(shaped.rows[0]["f"], Value::Float(1.5));
    assert_eq!(shaped.rows[0]["b"], Value::Bool(true));
    // A TEXT column keeps its text even when it looks like a number.
    assert_eq!(shaped.rows[0]["s"], text("42"));
}

/// ISO-8601 text under a timestamp column becomes the instant it denotes,
/// naive under `TIMESTAMP` and UTC under `TIMESTAMPTZ`; an integer string
/// carries no unit and stays text.
#[test]
fn timestamp_text_is_retyped_to_an_instant() {
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    let bytes = payload(
        &["ts", "tstz", "digits"],
        &[&[
            Some("2020-03-05 10:00:00"),
            Some("2020-03-05T10:00:00Z"),
            Some("1583402400000000"),
        ]],
    );
    let schema = announced(&[
        ("ts", DdlColType::Timestamp),
        ("tstz", DdlColType::Timestamptz),
        ("digits", DdlColType::Timestamp),
    ]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.rows[0]["ts"], Value::NaiveDateTime(at));
    assert_eq!(shaped.rows[0]["tstz"], Value::DateTime(at));
    assert_eq!(shaped.rows[0]["digits"], text("1583402400000000"));
}

/// A JSON number list under a float array column becomes an array of
/// floats. Other text stays text.
#[test]
fn vector_text_is_retyped_to_a_float_array() {
    let bytes = payload(&["v", "bad"], &[&[Some("[0.5, 1, -2.25]"), Some("{0.5}")]]);
    let schema = announced(&[
        ("v", DdlColType::Float4Array),
        ("bad", DdlColType::Float8Array),
    ]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(
        shaped.rows[0]["v"],
        Value::Array(vec![
            Value::Float(0.5),
            Value::Float(1.0),
            Value::Float(-2.25)
        ])
    );
    assert_eq!(shaped.rows[0]["bad"], text("{0.5}"));
}

/// A typed cell passes through as itself: an integer stays a number under
/// an INT column, an instant stays an instant (and renders at the edge as
/// the ISO-8601 text a `SELECT` of the same column renders), and SQL NULL
/// stays NULL.
#[test]
fn typed_cells_reach_the_row_as_themselves() {
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    let bytes = typed_payload(
        &["n", "at", "f", "gone"],
        vec![vec![
            Value::Integer(7),
            Value::NaiveDateTime(at),
            Value::Float(1.5),
            Value::Null,
        ]],
    );
    let schema = announced(&[
        ("n", DdlColType::Int8),
        ("at", DdlColType::Timestamp),
        ("f", DdlColType::Float8),
        ("gone", DdlColType::Text),
    ]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.rows[0]["n"], Value::Integer(7));
    assert_eq!(shaped.rows[0]["at"], Value::NaiveDateTime(at));
    assert_eq!(
        value_to_wire_json(&shaped.rows[0]["at"]),
        serde_json::Value::String("2020-03-05T10:00:00.000000Z".into())
    );
    assert_eq!(shaped.rows[0]["f"], Value::Float(1.5));
    assert_eq!(shaped.rows[0]["gone"], Value::Null);
}

/// The same instant stays typed when nothing was announced, and renders
/// as ISO-8601 at the edge, so the simple-query protocol shows what the
/// extended one does.
#[test]
fn an_instant_cell_renders_iso8601_without_a_projection() {
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    let bytes = typed_payload(&["at"], vec![vec![Value::DateTime(at)]]);
    let shaped = shape_returning_rows(&bytes, None, None, None, nodedb_crs::CustomCrsSet::empty())
        .expect("shape");
    assert_eq!(shaped.rows[0]["at"], Value::DateTime(at));
    assert_eq!(
        value_to_wire_json(&shaped.rows[0]["at"]),
        serde_json::Value::String("2020-03-05T10:00:00.000000Z".into())
    );
}

/// A value that does not parse as its announced type stays text rather
/// than becoming NULL — the encoder renders it verbatim.
#[test]
fn an_unparseable_cell_stays_text() {
    let bytes = payload(&["i"], &[&[Some("not a number")]]);
    let schema = announced(&[("i", DdlColType::Int8)]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.rows[0]["i"], text("not a number"));
}

/// A write that matched nothing still answers with the announced result
/// set, empty.
#[test]
fn an_empty_payload_keeps_the_announced_columns() {
    let schema = announced(&[("id", DdlColType::Text), ("score", DdlColType::Int8)]);
    let shaped = shape_returning_rows(
        &[],
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.columns, ["id", "score"]);
    assert!(shaped.rows.is_empty());
}

/// A payload with no rows still reports the announced columns, so the
/// DataRow count of zero is read against the right RowDescription.
#[test]
fn a_rowless_payload_keeps_the_announced_columns() {
    let bytes = payload(&[], &[]);
    let schema = announced(&[("id", DdlColType::Text)]);
    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.columns, ["id"]);
    assert!(shaped.rows.is_empty());
}

/// Bytes that are not a `RowsPayload` cannot honour the announced columns,
/// so the statement fails instead of shipping a substitute column the
/// client was never told about.
#[test]
fn a_malformed_payload_fails_when_columns_were_announced() {
    let schema = announced(&[("id", DdlColType::Text)]);
    assert!(
        shape_returning_rows(
            &[0xFF, 0xFE],
            Some(&schema),
            None,
            None,
            nodedb_crs::CustomCrsSet::empty()
        )
        .is_err()
    );
}

/// Bytes that are not a `RowsPayload` fail the statement with nothing
/// announced too: no substitute column stands in for the rows.
#[test]
fn a_malformed_payload_fails_when_nothing_was_announced() {
    let err = shape_returning_rows(
        &[0xFF, 0xFE],
        None,
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect_err("a malformed payload is refused");
    assert!(err.to_string().contains("RowsPayload"), "got: {err}");
}

#[test]
fn returning_star_preserves_declared_column_types() {
    use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};

    let bytes = typed_payload(
        &["id", "age", "active", "emb"],
        vec![vec![
            Value::Integer(1),
            Value::Integer(10),
            Value::Bool(true),
            Value::Array(vec![Value::Float(0.1), Value::Float(0.2)]),
        ]],
    );
    let schema = OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Int4,
            },
            OutputColumn {
                display_name: "age".into(),
                lookup_key: "age".into(),
                ty: DdlColType::Int4,
            },
            OutputColumn {
                display_name: "active".into(),
                lookup_key: "active".into(),
                ty: DdlColType::Bool,
            },
            OutputColumn {
                display_name: "emb".into(),
                lookup_key: "emb".into(),
                ty: DdlColType::Float4Array,
            },
        ],
        is_star: true,
        star: StarLayout {
            expanded: true,
            spans: vec![StarSpan {
                columns: 0..4,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
        ..OutputSchema::default()
    };

    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.columns, ["id", "age", "active", "emb"]);
    assert_eq!(
        shaped.column_types,
        [
            DdlColType::Int4,
            DdlColType::Int4,
            DdlColType::Bool,
            DdlColType::Float4Array,
        ]
    );
}

#[test]
fn open_returning_star_preserves_declared_types_and_defaults_dynamic_to_text() {
    use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};

    let bytes = payload(
        &["id", "age", "extra"],
        &[&[Some("a"), Some("10"), Some("x")]],
    );
    let schema = OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "age".into(),
                lookup_key: "age".into(),
                ty: DdlColType::Int4,
            },
        ],
        is_star: true,
        star: StarLayout {
            expanded: false,
            spans: vec![StarSpan {
                columns: 0..2,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
        ..OutputSchema::default()
    };

    let shaped = shape_returning_rows(
        &bytes,
        Some(&schema),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape");
    assert_eq!(shaped.columns, ["id", "age", "extra"]);
    assert_eq!(
        shaped.column_types,
        [DdlColType::Text, DdlColType::Int4, DdlColType::Text]
    );
    // `retype_cell` converted "10" to Value::Integer(10) under Int4.
    assert_eq!(shaped.rows[0]["age"], Value::Integer(10));
}
