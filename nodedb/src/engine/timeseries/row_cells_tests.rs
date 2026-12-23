use super::*;
use crate::engine::timeseries::columnar_memtable::TimeKind;

const MILLIS: ColumnType = ColumnType::Timestamp(TimeKind::Millis);

/// A column shorter than the partition, a real corrupt state, is an error
/// for every column type. Indexing it panics a Data Plane core.
#[test]
fn a_row_past_the_column_is_an_error() {
    let dicts = HashMap::new();
    let short = [
        (ColumnData::Timestamp(vec![1].into()), MILLIS),
        (ColumnData::Int64(vec![1].into()), ColumnType::Int64),
        (ColumnData::Float64(vec![1.0].into()), ColumnType::Float64),
        (ColumnData::Symbol(vec![0]), ColumnType::Symbol),
        (ColumnData::Decimal(vec![None]), ColumnType::Decimal(None)),
        (ColumnData::Uuid(vec![None]), ColumnType::Uuid),
        (ColumnData::Bool(vec![None]), ColumnType::Bool),
    ];
    for (data, ty) in &short {
        assert!(matches!(
            read_partition_cell(data, *ty, 0, &dicts, 1),
            Err(PartitionCellError::RowOutOfRange { row: 1 })
        ));
    }
}

/// A column of another type than its schema declares is an error. The
/// `as_*` accessors reach `unreachable!` on it.
#[test]
fn a_column_of_the_wrong_type_is_an_error() {
    let dicts = HashMap::new();
    let floats = ColumnData::Float64(vec![1.0].into());
    for ty in [
        MILLIS,
        ColumnType::Int64,
        ColumnType::Symbol,
        ColumnType::Text,
        ColumnType::Decimal(None),
        ColumnType::Uuid,
        ColumnType::Bool,
    ] {
        assert!(matches!(
            read_partition_cell(&floats, ty, 0, &dicts, 0),
            Err(PartitionCellError::TypeMismatch { .. })
        ));
    }
}

/// A healthy column decodes to its typed value. A symbol the
/// dictionary does not hold and a NULL cell read as NULL. A NaN reads as NaN.
#[test]
fn a_healthy_column_decodes_to_its_value() {
    let dicts = HashMap::new();
    let cases = [
        (
            ColumnData::Timestamp(vec![7].into()),
            MILLIS,
            Value::Integer(7),
        ),
        (
            ColumnData::Int64(vec![7].into()),
            ColumnType::Int64,
            Value::Integer(7),
        ),
        (
            ColumnData::Float64(vec![1.5].into()),
            ColumnType::Float64,
            Value::Float(1.5),
        ),
        (
            ColumnData::nulls(ColumnType::Float64, 1),
            ColumnType::Float64,
            Value::Null,
        ),
        (
            ColumnData::nulls(ColumnType::Int64, 1),
            ColumnType::Int64,
            Value::Null,
        ),
        (ColumnData::nulls(MILLIS, 1), MILLIS, Value::Null),
        (ColumnData::Symbol(vec![9]), ColumnType::Symbol, Value::Null),
        (
            ColumnData::Decimal(vec![Some("12345678901234567.89".parse().expect("decimal"))]),
            ColumnType::Decimal(None),
            Value::Decimal("12345678901234567.89".parse().expect("decimal")),
        ),
        (
            ColumnData::Uuid(vec![Some(
                *uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000")
                    .expect("uuid")
                    .as_bytes(),
            )]),
            ColumnType::Uuid,
            Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
        ),
        (
            ColumnData::Bool(vec![Some(true)]),
            ColumnType::Bool,
            Value::Bool(true),
        ),
        (
            ColumnData::Decimal(vec![None]),
            ColumnType::Decimal(None),
            Value::Null,
        ),
    ];
    for (data, ty, expected) in &cases {
        assert_eq!(
            &read_partition_cell(data, *ty, 0, &dicts, 0).expect("reads"),
            expected
        );
    }
}

#[test]
fn a_stored_nan_reads_as_nan() {
    let data = ColumnData::Float64(vec![f64::NAN].into());
    let cell = read_partition_cell(&data, ColumnType::Float64, 0, &HashMap::new(), 0);
    assert!(matches!(cell, Ok(Value::Float(f)) if f.is_nan()));
}

/// The identity ignores field order and absent cells.
#[test]
fn the_identity_is_order_free() {
    let a: HashMap<String, Value> = [
        ("host".to_string(), Value::String("h1".into())),
        ("v".to_string(), Value::Float(1.5)),
        ("_ts_system".to_string(), Value::Integer(7)),
    ]
    .into_iter()
    .collect();
    let mut b = HashMap::new();
    b.insert("_ts_system".to_string(), Value::Integer(7));
    b.insert("v".to_string(), Value::Float(1.5));
    b.insert("host".to_string(), Value::String("h1".into()));
    b.insert("gone".to_string(), Value::Null);
    assert_eq!(row_identity(&a).expect("a"), row_identity(&b).expect("b"));
    b.insert("_ts_system".to_string(), Value::Integer(8));
    assert_ne!(row_identity(&a).expect("a"), row_identity(&b).expect("b"));
}
