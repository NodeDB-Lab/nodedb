use super::*;
use arrow::array::ArrayRef;
use arrow::datatypes::{Field, Schema};

fn make_test_parquet(rows: &[(&str, i64, &str)]) -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("_id", DataType::Utf8, false),
        Field::new("age", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
    ]));

    let ids: Vec<&str> = rows.iter().map(|(id, _, _)| *id).collect();
    let ages: Vec<i64> = rows.iter().map(|(_, age, _)| *age).collect();
    let names: Vec<&str> = rows.iter().map(|(_, _, name)| *name).collect();

    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(ids)) as ArrayRef,
            Arc::new(Int64Array::from(ages)) as ArrayRef,
            Arc::new(StringArray::from(names)) as ArrayRef,
        ],
    )
    .unwrap();

    let props = parquet::file::properties::WriterProperties::builder()
        .set_statistics_enabled(parquet::file::properties::EnabledStatistics::Page)
        .set_max_row_group_row_count(Some(2)) // Small row groups for testing pruning.
        .build();

    let mut buf: Vec<u8> = Vec::new();
    let mut writer = parquet::arrow::ArrowWriter::try_new(&mut buf, schema, Some(props)).unwrap();
    writer.write(&batch).unwrap();
    writer.close().unwrap();
    buf
}

#[test]
fn no_filters_returns_all_rows() {
    let parquet = make_test_parquet(&[("d1", 25, "alice"), ("d2", 30, "bob")]);
    let batches =
        read_parquet_filtered(&parquet, &[], &[], &nodedb_crs::CrsContext::builtin_only()).unwrap();
    let total_rows: usize = batches.iter().map(|b| b.num_rows()).sum();
    assert_eq!(total_rows, 2);
}

#[test]
fn row_level_filter_applies() {
    let parquet = make_test_parquet(&[
        ("d1", 20, "alice"),
        ("d2", 30, "bob"),
        ("d3", 25, "charlie"),
    ]);

    let filters = vec![ScanFilter {
        field: "age".into(),
        op: crate::bridge::scan_filter::FilterOp::Gt,
        value: nodedb_types::Value::Integer(25),
        clauses: vec![],
        expr: None,
    }];

    let batches = read_parquet_filtered(
        &parquet,
        &filters,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    let rows = batches_to_document_rows(&batches);

    // Only bob (age=30) should match age > 25.
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "d2");
}

/// A `FilterOp::Expr` predicate that divides by a zero-valued column
/// must fail the whole cold-storage read with the
/// typed `crate::Error::DivisionByZero`, not the generic `ColdStorage`
/// the pre-fix `ArrowError` conversion collapsed it to (verified at the
/// SQL/pgwire layer as `XX000` vs `22012` — this is the storage-layer
/// unit underneath that behavior).
#[test]
fn expr_predicate_division_by_zero_returns_typed_error() {
    use nodedb_query::expr::{BinaryOp, SqlExpr};

    let parquet = make_test_parquet(&[("d1", 0, "alice"), ("d2", 30, "bob")]);

    let filters = vec![ScanFilter {
        field: String::new(),
        op: crate::bridge::scan_filter::FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: vec![],
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(10))),
            op: BinaryOp::Div,
            right: Box::new(SqlExpr::Column("age".into())),
        }),
    }];

    let err = read_parquet_filtered(
        &parquet,
        &filters,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap_err();
    assert!(
        matches!(err, crate::Error::DivisionByZero),
        "expected crate::Error::DivisionByZero, got: {err:?}"
    );
}

/// Control: the same expression predicate over rows that never divide
/// by zero still filters correctly — the fix must not turn every
/// `FilterOp::Expr` predicate into an error.
#[test]
fn expr_predicate_valid_division_still_filters() {
    use nodedb_query::expr::{BinaryOp, SqlExpr};

    let parquet = make_test_parquet(&[("d1", 2, "alice"), ("d2", 30, "bob")]);

    // `10 / age > 1` is true only for d1 (10/2 = 5 > 1); d2 (10/30 = 0) fails.
    let filters = vec![ScanFilter {
        field: String::new(),
        op: crate::bridge::scan_filter::FilterOp::Expr,
        value: nodedb_types::Value::Null,
        clauses: vec![],
        expr: Some(SqlExpr::BinaryOp {
            left: Box::new(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(10))),
                op: BinaryOp::Div,
                right: Box::new(SqlExpr::Column("age".into())),
            }),
            op: BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(nodedb_types::Value::Integer(1))),
        }),
    }];

    let batches = read_parquet_filtered(
        &parquet,
        &filters,
        &[],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    let rows = batches_to_document_rows(&batches);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0, "d1");
}

#[test]
fn projection_limits_columns() {
    let parquet = make_test_parquet(&[("d1", 25, "alice")]);
    let batches = read_parquet_filtered(
        &parquet,
        &[],
        &["name".into()],
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();
    assert!(!batches.is_empty());
    assert_eq!(batches[0].num_columns(), 1);
}

#[test]
fn batches_to_rows_conversion() {
    let parquet = make_test_parquet(&[("d1", 25, "alice"), ("d2", 30, "bob")]);
    let batches =
        read_parquet_filtered(&parquet, &[], &[], &nodedb_crs::CrsContext::builtin_only()).unwrap();
    let rows = batches_to_document_rows(&batches);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].0, "d1");
    assert_eq!(rows[1].0, "d2");

    // Verify the value is valid msgpack with the expected fields.
    let doc = nodedb_types::value_from_msgpack(&rows[0].1).unwrap();
    assert_eq!(
        doc.get("name"),
        Some(&nodedb_types::Value::String("alice".into()))
    );
    assert_eq!(doc.get("age"), Some(&nodedb_types::Value::Integer(25)));
}

/// Text statistics that are not UTF-8 bound nothing, so the row group is read.
#[test]
fn text_statistics_that_are_not_utf8_keep_the_row_group() {
    use parquet::data_type::ByteArray;
    let bounds = |min: &[u8], max: &[u8]| {
        Statistics::byte_array(
            Some(ByteArray::from(min.to_vec())),
            Some(ByteArray::from(max.to_vec())),
            None,
            Some(0),
            false,
        )
    };
    let value = Value::String("m".into());
    assert!(stat_might_contain(&bounds(b"a", b"z"), &value));
    assert!(!stat_might_contain(&bounds(b"n", b"z"), &value));
    assert!(stat_might_contain(&bounds(b"a", b"z\xff"), &value));
    assert!(stat_might_contain(&bounds(b"\xff", b"\xff"), &value));
}
