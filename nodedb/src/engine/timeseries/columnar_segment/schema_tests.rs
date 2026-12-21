use super::*;

#[test]
fn schema_roundtrip() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("cpu".into(), ColumnType::Float64),
            ("host".into(), ColumnType::Symbol),
            ("msg".into(), ColumnType::Text),
            ("plain".into(), ColumnType::Decimal(None)),
            (
                "price".into(),
                ColumnType::Decimal(Some(TsDecimalTypmod {
                    precision: 10,
                    scale: 2,
                })),
            ),
            ("device".into(), ColumnType::Uuid),
            ("ok".into(), ColumnType::Bool),
        ],
        timestamp_idx: 0,
        codecs: vec![
            ColumnCodec::DoubleDelta,
            ColumnCodec::Gorilla,
            ColumnCodec::Raw,
            ColumnCodec::Raw,
            ColumnCodec::Lz4,
            ColumnCodec::Lz4,
            ColumnCodec::Lz4,
            ColumnCodec::Lz4,
        ],
    };
    let json = sonic_rs::to_vec(&schema_to_json(&schema)).unwrap();
    let parsed: SchemaJson = sonic_rs::from_slice(&json).unwrap();
    let recovered = schema_from_parsed(&parsed).unwrap();

    assert_eq!(recovered.columns, schema.columns);
    assert_eq!(recovered.timestamp_idx, 0);
    assert_eq!(recovered.codecs, schema.codecs);
}

/// Every time kind has its own on-disk type name and reads back as itself.
#[test]
fn schema_keeps_the_time_kind_of_every_time_column() {
    let schema = ColumnarSchema {
        columns: vec![
            (
                "ts".into(),
                ColumnType::Timestamp(TimeKind::Instant(InstantKind::Naive)),
            ),
            (
                "seen_at".into(),
                ColumnType::Timestamp(TimeKind::Instant(InstantKind::Utc)),
            ),
            ("_ts_system".into(), ColumnType::Timestamp(TimeKind::Millis)),
        ],
        timestamp_idx: 0,
        codecs: vec![ColumnCodec::Auto; 3],
    };
    let entries = schema_to_json(&schema);
    assert_eq!(entries[0].col_type, TYPE_INSTANT_NAIVE);
    assert_eq!(entries[1].col_type, TYPE_INSTANT_UTC);
    assert_eq!(entries[2].col_type, TYPE_TIMESTAMP);

    let json = sonic_rs::to_vec(&entries).unwrap();
    let parsed: SchemaJson = sonic_rs::from_slice(&json).unwrap();
    let recovered = schema_from_parsed(&parsed).unwrap();
    assert_eq!(recovered.columns, schema.columns);
    assert_eq!(recovered.timestamp_idx, 0);
}
