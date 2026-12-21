use super::*;

#[test]
fn high_precision_decimals_round_trip_exactly() {
    let cells = vec![
        Some("0.1000000000000000001".parse().expect("decimal")),
        None,
        Some("12345678901234567.89".parse().expect("decimal")),
        Some("-79228162514264337593543950335".parse().expect("decimal")),
    ];
    let raw = decimal_cells_to_bytes(&cells);
    assert_eq!(decimal_cells_from_bytes(&raw).expect("decode"), cells);
}

#[test]
fn uuid_and_bool_cells_round_trip() {
    let uuids = vec![Some([7u8; 16]), None, Some([0u8; 16])];
    let raw = wide_cells_to_bytes(&uuids);
    assert_eq!(wide_cells_from_bytes(&raw).expect("decode"), uuids);
    let bools = vec![Some(true), None, Some(false)];
    let raw = bool_cells_to_bytes(&bools);
    assert_eq!(bool_cells_from_bytes(&raw).expect("decode"), bools);
}

#[test]
fn malformed_cells_are_corrupt() {
    assert!(matches!(
        wide_cells_from_bytes(&[1, 2, 3]),
        Err(SegmentError::Corrupt(_))
    ));
    let mut bad_validity = wide_cells_to_bytes(&[Some([1; 16])]);
    bad_validity[0] = 9;
    assert!(matches!(
        wide_cells_from_bytes(&bad_validity),
        Err(SegmentError::Corrupt(_))
    ));
    assert!(matches!(
        bool_cells_from_bytes(&[3]),
        Err(SegmentError::Corrupt(_))
    ));
    let mut bad_scale = [0u8; 16];
    bad_scale[2] = 29;
    let raw = wide_cells_to_bytes(&[Some(bad_scale)]);
    assert!(matches!(
        decimal_cells_from_bytes(&raw),
        Err(SegmentError::Corrupt(_))
    ));
}

/// A memtable flush stores DECIMAL, UUID and BOOLEAN cells exactly: the
/// flushed partition reads back every high-precision decimal, UUID,
/// boolean and NULL as ingested, and its schema keeps the types.
#[test]
fn a_flush_round_trips_typed_cells_exactly() {
    use super::super::super::columnar_memtable::{
        ColumnData, ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig,
        ColumnarSchema, TimeKind,
    };
    use super::super::{ColumnarSegmentReader, ColumnarSegmentWriter};

    let decimals: Vec<rust_decimal::Decimal> = [
        "0.1000000000000000001",
        "12345678901234567.89",
        "-0.0000000000000000000000000001",
    ]
    .iter()
    .map(|d| d.parse().expect("decimal"))
    .collect();
    let uuid = *uuid::Uuid::parse_str("550e8400-e29b-41d4-a716-446655440000")
        .expect("uuid")
        .as_bytes();
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("price".into(), ColumnType::Decimal(None)),
            ("device".into(), ColumnType::Uuid),
            ("ok".into(), ColumnType::Bool),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 4],
    };
    let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    for (i, d) in decimals.iter().enumerate() {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_000 + i as i64),
                ColumnValue::decimal(*d),
                ColumnValue::Uuid(uuid),
                ColumnValue::Bool(i % 2 == 0),
            ],
        )
        .expect("ingest");
    }
    mt.ingest_row(
        1,
        &[
            ColumnValue::Timestamp(2_000),
            ColumnValue::Null,
            ColumnValue::Null,
            ColumnValue::Null,
        ],
    )
    .expect("ingest NULLs");
    assert_eq!(
        mt.column(1).as_decimals()[..3],
        decimals.iter().copied().map(Some).collect::<Vec<_>>()[..]
    );

    let tmp = tempfile::TempDir::new().expect("tempdir");
    let writer = ColumnarSegmentWriter::new(tmp.path());
    writer
        .write_partition("ts-typed", &mt.flush_view(), 86_400_000, 1, None)
        .expect("flush");
    let dir = tmp.path().join("ts-typed");
    let read_schema = ColumnarSegmentReader::read_schema(&dir, None).expect("schema");
    assert_eq!(read_schema.columns, mt.schema().columns);

    let price = ColumnarSegmentReader::read_column(&dir, "price", ColumnType::Decimal(None), None)
        .expect("price");
    let mut expected: Vec<Option<rust_decimal::Decimal>> =
        decimals.iter().copied().map(Some).collect();
    expected.push(None);
    assert!(matches!(&price, ColumnData::Decimal(cells) if *cells == expected));
    // The scale survives too: the stored decimal is the one ingested.
    assert_eq!(
        price.as_decimals()[1].map(|d| d.to_string()),
        Some("12345678901234567.89".to_string())
    );
    let device =
        ColumnarSegmentReader::read_column(&dir, "device", ColumnType::Uuid, None).expect("device");
    assert_eq!(
        device.as_uuids(),
        &[Some(uuid), Some(uuid), Some(uuid), None]
    );
    let ok = ColumnarSegmentReader::read_column(&dir, "ok", ColumnType::Bool, None).expect("ok");
    assert_eq!(ok.as_bools(), &[Some(true), Some(false), Some(true), None]);
}
