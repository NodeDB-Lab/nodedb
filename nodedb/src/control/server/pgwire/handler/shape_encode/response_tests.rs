use futures::StreamExt;
use nodedb_types::Value;
use pgwire::api::portal::Format;
use pgwire::api::results::{FieldFormat, QueryResponse, Response};
use pgwire::error::PgWireError;

use super::shaped_query_response;
use crate::control::server::response_shape::types::{DdlColType, ShapedRow, ShapedRows};

type DataRow = pgwire::messages::data::DataRow;

/// Drain a `QueryResponse` stream into a `Vec` of per-row results.
async fn drain_results(mut qr: QueryResponse) -> Vec<Result<DataRow, PgWireError>> {
    let mut rows = Vec::new();
    while let Some(r) = qr.data_rows.next().await {
        rows.push(r);
    }
    rows
}

/// Drain a `QueryResponse` stream into a `Vec` of `DataRow`s.
async fn drain(qr: QueryResponse) -> Vec<DataRow> {
    drain_results(qr)
        .await
        .into_iter()
        .map(|r| r.unwrap())
        .collect()
}

/// Read the raw bytes of field `idx` from a `DataRow` (or `None` for SQL
/// NULL), without assuming UTF-8 — used to inspect binary-format cells.
///
/// Wire format: 4-byte big-endian length + bytes per field; a negative
/// length denotes SQL NULL.
fn field_bytes(row: &DataRow, idx: usize) -> Option<Vec<u8>> {
    let data = &row.data;
    let mut offset = 0usize;
    for field_i in 0..=idx {
        if offset + 4 > data.len() {
            return None;
        }
        let len = i32::from_be_bytes([
            data[offset],
            data[offset + 1],
            data[offset + 2],
            data[offset + 3],
        ]);
        offset += 4;
        if len < 0 {
            if field_i == idx {
                return None;
            }
            continue;
        }
        let len = len as usize;
        if offset + len > data.len() {
            return None;
        }
        if field_i == idx {
            return Some(data[offset..offset + len].to_vec());
        }
        offset += len;
    }
    None
}

/// Read the text value of field `idx` from a `DataRow`'s raw wire buffer.
fn field_text(row: &DataRow, idx: usize) -> Option<String> {
    field_bytes(row, idx).map(|b| String::from_utf8(b).unwrap())
}

fn make_shaped(columns: &[&str], rows: Vec<ShapedRow>) -> ShapedRows {
    let columns: Vec<String> = columns.iter().map(|s| s.to_string()).collect();
    let column_types = ShapedRows::text_types(columns.len());
    ShapedRows {
        columns,
        column_types,
        rows,
        notice: None,
    }
}

fn shaped_typed(columns: &[&str], column_types: Vec<DdlColType>, row: ShapedRow) -> ShapedRows {
    ShapedRows {
        columns: columns.iter().map(|s| s.to_string()).collect(),
        column_types,
        rows: vec![row],
        notice: None,
    }
}

fn obj(pairs: &[(&str, Value)]) -> ShapedRow {
    pairs
        .iter()
        .map(|(k, v)| (k.to_string(), v.clone()))
        .collect()
}

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

fn query_of(response: Response) -> QueryResponse {
    let Response::Query(qr) = response else {
        panic!("expected Query response");
    };
    qr
}

#[tokio::test]
async fn string_cell_renders_verbatim() {
    let shaped = make_shaped(&["a"], vec![obj(&[("a", text("hello"))])]);
    let (response, notice) = shaped_query_response(shaped, &Format::UnifiedText);
    assert!(notice.is_none());
    let rows = drain(query_of(response)).await;
    assert_eq!(field_text(&rows[0], 0).as_deref(), Some("hello"));
}

#[tokio::test]
async fn bool_cells_render_as_t_f_not_true_false() {
    let shaped = make_shaped(
        &["a"],
        vec![
            obj(&[("a", Value::Bool(true))]),
            obj(&[("a", Value::Bool(false))]),
        ],
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let rows = drain(query_of(response)).await;
    assert_eq!(field_text(&rows[0], 0).as_deref(), Some("t"));
    assert_eq!(field_text(&rows[1], 0).as_deref(), Some("f"));
}

#[tokio::test]
async fn number_cells_render_as_postgres_text() {
    let shaped = make_shaped(
        &["a"],
        vec![
            obj(&[("a", Value::Integer(42))]),
            obj(&[("a", Value::Float(0.0))]),
        ],
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let rows = drain(query_of(response)).await;
    assert_eq!(field_text(&rows[0], 0).as_deref(), Some("42"));
    assert_eq!(field_text(&rows[1], 0).as_deref(), Some("0"));
}

#[tokio::test]
async fn null_and_missing_column_both_encode_as_sql_null() {
    let shaped = make_shaped(&["a", "b"], vec![obj(&[("a", Value::Null)])]);
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let rows = drain(query_of(response)).await;
    // "a" was an explicit NULL cell.
    assert_eq!(field_text(&rows[0], 0), None);
    // "b" was entirely absent from the row object.
    assert_eq!(field_text(&rows[0], 1), None);
}

#[tokio::test]
async fn column_order_is_preserved() {
    let shaped = make_shaped(
        &["b", "a"],
        vec![obj(&[("a", text("first")), ("b", text("second"))])],
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let rows = drain(query_of(response)).await;
    assert_eq!(field_text(&rows[0], 0).as_deref(), Some("second"));
    assert_eq!(field_text(&rows[0], 1).as_deref(), Some("first"));
}

/// A user `SELECT` of typed columns on the simple-query path must report
/// the correct RowDescription type OID AND render each cell in that type's
/// PostgreSQL text form — the two halves that must land together.
#[tokio::test]
async fn typed_columns_report_correct_oid_and_text() {
    use pgwire::api::Type;

    let at = nodedb_types::NdbDateTime::from_micros(0);
    let shaped = shaped_typed(
        &["i", "f", "b", "ts"],
        vec![
            DdlColType::Int8,
            DdlColType::Float8,
            DdlColType::Bool,
            DdlColType::Timestamp,
        ],
        obj(&[
            ("i", Value::Integer(42)),
            // Integral float renders Postgres-style "0" (shortest form) via
            // the native float encoder, not serde's "0.0".
            ("f", Value::Float(0.0)),
            ("b", Value::Bool(true)),
            // The Unix epoch as a typed instant → ISO-8601 text.
            ("ts", Value::NaiveDateTime(at)),
        ]),
    );

    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let qr = query_of(response);
    // RowDescription OIDs are the typed ones, not TEXT.
    let schema = qr.row_schema.clone();
    assert_eq!(schema[0].datatype(), &Type::INT8);
    assert_eq!(schema[1].datatype(), &Type::FLOAT8);
    assert_eq!(schema[2].datatype(), &Type::BOOL);
    assert_eq!(schema[3].datatype(), &Type::TIMESTAMP);

    let rows = drain(qr).await;
    assert_eq!(field_text(&rows[0], 0).as_deref(), Some("42"));
    assert_eq!(field_text(&rows[0], 1).as_deref(), Some("0"));
    assert_eq!(field_text(&rows[0], 2).as_deref(), Some("t"));
    assert_eq!(
        field_text(&rows[0], 3).as_deref(),
        Some("1970-01-01 00:00:00")
    );
}

/// An instant cell renders as its ISO-8601 text under a TEXT column and
/// under a TIMESTAMP column alike, and a byte cell as `\x` hex.
#[tokio::test]
async fn instant_and_byte_cells_render_through_the_edge_conversion() {
    let at = nodedb_types::NdbDateTime::from_micros(1_583_402_400_000_000);
    let shaped = shaped_typed(
        &["t", "ts", "blob"],
        vec![DdlColType::Text, DdlColType::Timestamp, DdlColType::Text],
        obj(&[
            ("t", Value::NaiveDateTime(at)),
            ("ts", Value::NaiveDateTime(at)),
            ("blob", Value::Bytes(vec![0, 255, 7])),
        ]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let rows = drain(query_of(response)).await;
    assert_eq!(
        field_text(&rows[0], 0).as_deref(),
        Some("2020-03-05T10:00:00.000000Z")
    );
    assert_eq!(
        field_text(&rows[0], 1).as_deref(),
        Some("2020-03-05 10:00:00")
    );
    assert_eq!(field_text(&rows[0], 2).as_deref(), Some("\\x00ff07"));
}

/// An ISO string under a TIMESTAMP column re-parses, so the row renders
/// the canonical ISO-8601 form, not the stored spelling.
#[tokio::test]
async fn iso_text_under_timestamp_renders_canonical_iso8601() {
    let shaped = shaped_typed(
        &["ts"],
        vec![DdlColType::Timestamp],
        obj(&[("ts", text("2020-03-05 10:00:00"))]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let rows = drain(query_of(response)).await;
    assert_eq!(
        field_text(&rows[0], 0).as_deref(),
        Some("2020-03-05 10:00:00")
    );
}

/// An integer under a TIMESTAMP column is a row-encode error naming the
/// column — never a guessed epoch unit.
#[tokio::test]
async fn integer_under_timestamp_column_is_an_error_naming_the_column() {
    let shaped = shaped_typed(
        &["created_at"],
        vec![DdlColType::Timestamp],
        obj(&[("created_at", Value::Integer(1_583_402_400_000_000))]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedText);
    let results = drain_results(query_of(response)).await;
    let err = results
        .into_iter()
        .next()
        .expect("one row")
        .expect_err("an integer under a timestamp column must not encode");
    let PgWireError::UserError(info) = err else {
        panic!("expected a UserError, got {err:?}");
    };
    assert!(
        info.message
            .contains("column \"created_at\" holds an integer where a timestamp is required"),
        "message must name the column, got: {}",
        info.message
    );
}

/// Binary `timestamp` cells are the big-endian `i64` of microseconds
/// since the PostgreSQL epoch (2000-01-01), and the RowDescription
/// advertises `FieldFormat::Binary`.
#[tokio::test]
async fn binary_timestamp_encodes_pg_epoch_micros() {
    let micros = 1_583_402_400_000_000i64;
    let at = nodedb_types::NdbDateTime::from_micros(micros);
    let shaped = shaped_typed(
        &["ts", "tstz"],
        vec![DdlColType::Timestamp, DdlColType::Timestamptz],
        obj(&[
            ("ts", Value::NaiveDateTime(at)),
            ("tstz", Value::DateTime(at)),
        ]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedBinary);
    let qr = query_of(response);
    for f in qr.row_schema.iter() {
        assert_eq!(f.format(), FieldFormat::Binary);
    }
    let rows = drain(qr).await;
    let expected = (micros - 946_684_800_000_000).to_be_bytes().to_vec();
    assert_eq!(field_bytes(&rows[0], 0), Some(expected.clone()));
    assert_eq!(field_bytes(&rows[0], 1), Some(expected));
}

#[tokio::test]
async fn notice_is_preserved_not_dropped() {
    let mut shaped = make_shaped(&["a"], vec![obj(&[("a", text("x"))])]);
    shaped.notice = Some("heads up".to_owned());
    let (_response, notice) = shaped_query_response(shaped, &Format::UnifiedText);
    assert_eq!(notice.as_deref(), Some("heads up"));
}

/// A binary-format request for the supported scalar types encodes each
/// cell in its PostgreSQL binary wire form (big-endian), and the
/// RowDescription advertises `FieldFormat::Binary`.
#[tokio::test]
async fn binary_format_encodes_scalar_wire_bytes() {
    let shaped = shaped_typed(
        &["i", "f", "b", "t"],
        vec![
            DdlColType::Int8,
            DdlColType::Float8,
            DdlColType::Bool,
            DdlColType::Text,
        ],
        obj(&[
            ("i", Value::Integer(42)),
            ("f", Value::Float(1.5)),
            ("b", Value::Bool(true)),
            ("t", text("hello")),
        ]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedBinary);
    let qr = query_of(response);
    // RowDescription advertises Binary for every column.
    for f in qr.row_schema.iter() {
        assert_eq!(f.format(), FieldFormat::Binary);
    }
    let rows = drain(qr).await;
    // int8 -> 8-byte big-endian.
    assert_eq!(field_bytes(&rows[0], 0), Some(42i64.to_be_bytes().to_vec()));
    // float8 -> IEEE-754 big-endian bits.
    assert_eq!(
        field_bytes(&rows[0], 1),
        Some(1.5f64.to_be_bytes().to_vec())
    );
    // bool -> single byte 0x01.
    assert_eq!(field_bytes(&rows[0], 2), Some(vec![1u8]));
    // text -> raw UTF-8 bytes (binary text is identical bytes).
    assert_eq!(field_bytes(&rows[0], 3), Some(b"hello".to_vec()));
}

/// A per-column format vector: only the columns whose format is Binary are
/// binary-encoded; the rest stay text. Mirrors an `Individual` Bind.
#[tokio::test]
async fn mixed_formats_are_per_column() {
    let shaped = shaped_typed(
        &["i", "j"],
        vec![DdlColType::Int8, DdlColType::Int8],
        obj(&[("i", Value::Integer(7)), ("j", Value::Integer(9))]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::Individual(vec![1, 0]));
    let rows = drain(query_of(response)).await;
    // Column 0 binary: 8 raw bytes.
    assert_eq!(field_bytes(&rows[0], 0), Some(7i64.to_be_bytes().to_vec()));
    // Column 1 text: ASCII "9".
    assert_eq!(field_text(&rows[0], 1).as_deref(), Some("9"));
}

/// Under a binary request the text-form types advertise text format and
/// send text bytes: `bytea` as `\x` hex, `numeric`, `uuid`, and a float
/// array as its `{...}` literal. The binary-capable column next to them
/// stays binary.
#[tokio::test]
async fn binary_request_keeps_text_form_types_in_text() {
    let shaped = shaped_typed(
        &["n", "raw", "price", "uid", "emb"],
        vec![
            DdlColType::Int8,
            DdlColType::Bytea,
            DdlColType::Numeric,
            DdlColType::Uuid,
            DdlColType::Float4Array,
        ],
        obj(&[
            ("n", Value::Integer(5)),
            ("raw", Value::Bytes(vec![1, 2, 0xff])),
            ("price", Value::Decimal(rust_decimal::Decimal::new(1250, 2))),
            (
                "uid",
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
            (
                "emb",
                Value::Array(vec![Value::Float(0.5), Value::Float(1.25)]),
            ),
        ]),
    );
    let (response, _notice) = shaped_query_response(shaped, &Format::UnifiedBinary);
    let qr = query_of(response);
    let formats: Vec<FieldFormat> = qr.row_schema.iter().map(|f| f.format()).collect();
    assert_eq!(
        formats,
        vec![
            FieldFormat::Binary,
            FieldFormat::Text,
            FieldFormat::Text,
            FieldFormat::Text,
            FieldFormat::Text
        ]
    );
    let rows = drain(qr).await;
    assert_eq!(field_bytes(&rows[0], 0), Some(5i64.to_be_bytes().to_vec()));
    assert_eq!(field_text(&rows[0], 1).as_deref(), Some("\\x0102ff"));
    assert_eq!(field_text(&rows[0], 2).as_deref(), Some("12.50"));
    assert_eq!(
        field_text(&rows[0], 3).as_deref(),
        Some("550e8400-e29b-41d4-a716-446655440000")
    );
    assert_eq!(field_text(&rows[0], 4).as_deref(), Some("{0.5,1.25}"));
}

#[tokio::test]
async fn returning_statement_tail_never_drops_query_response_when_empty() {
    use super::{ReturningTail, push_statement_tail};
    use crate::control::server::response_shape::schema::OutputColumn;

    let sessions = crate::control::server::shared::session::SessionStore::new();
    let session_id = crate::control::server::shared::session::SessionId::LegacySocket(
        ([127, 0, 0, 1], 0).into(),
    );
    let projection = crate::control::server::response_shape::schema::OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "n".into(),
                lookup_key: "n".into(),
                ty: DdlColType::Int8,
            },
        ],
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    };
    for (verb, expected_tag) in [("UPDATE", "UPDATE"), ("DELETE", "DELETE")] {
        let mut responses = Vec::new();
        push_statement_tail(
            &mut responses,
            ReturningTail {
                rows: None,
                verb: Some(verb),
                projection: Some(&projection),
                tag: None,
                result_formats: &Format::UnifiedText,
                session_id,
                sessions: &sessions,
            },
        );
        assert_eq!(responses.len(), 1);
        let qr = query_of(responses.pop().expect("query response"));
        assert_eq!(qr.command_tag(), expected_tag);
        assert_eq!(qr.row_schema.len(), 2);
        assert_eq!(qr.row_schema[0].name(), "id");
        assert_eq!(qr.row_schema[1].name(), "n");
        assert!(drain(qr).await.is_empty());
    }
}
