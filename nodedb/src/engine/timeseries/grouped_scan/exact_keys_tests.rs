use super::*;

#[test]
fn equal_decimals_of_any_scale_share_a_code() {
    let cells: Vec<Option<rust_decimal::Decimal>> = vec![
        Some("1.50".parse().expect("decimal")),
        None,
        Some("1.5".parse().expect("decimal")),
        Some("0.1000000000000000001".parse().expect("decimal")),
    ];
    let (codes, reps) = intern(cells.iter().map(|cell| cell.map(decimal_identity)));
    assert_eq!(codes, vec![0, NULL_CODE, 0, 1]);
    assert_eq!(reps.len(), 2);
    // The representative is the first-seen key, with its scale.
    let first = reps[0].expect("representative");
    assert_eq!(first.to_string(), "1.50");
    assert_eq!(
        reps[1],
        Some("0.1000000000000000001".parse().expect("decimal"))
    );
}

/// A grouped aggregate over DECIMAL cells is exact, and a UUID or
/// DECIMAL GROUP BY column groups by value: SUM and AVG keep every
/// digit, MIN and MAX return the stored decimals, and `1.5` and `1.50`
/// are one group.
#[test]
fn grouped_decimal_aggregates_are_exact() {
    use super::super::super::columnar_memtable::{
        ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
    };
    use super::super::{GroupCell, aggregate_memtable};
    use nodedb_types::Value;

    let dec = |s: &str| -> rust_decimal::Decimal { s.parse().expect("decimal") };
    let a = *uuid::Uuid::from_u128(1).as_bytes();
    let b = *uuid::Uuid::from_u128(2).as_bytes();
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("device".into(), ColumnType::Uuid),
            ("price".into(), ColumnType::Decimal(None)),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    for (i, (device, price)) in [
        (a, "0.1000000000000000001"),
        (a, "0.2000000000000000002"),
        (b, "1.5"),
        (b, "1.50"),
    ]
    .iter()
    .enumerate()
    {
        mt.ingest_row(
            1,
            &[
                ColumnValue::Timestamp(1_000 + i as i64),
                ColumnValue::Uuid(*device),
                ColumnValue::decimal(dec(price)),
            ],
        )
        .expect("ingest");
    }
    let aggregates = [
        ("sum".to_string(), "price".to_string()),
        ("avg".to_string(), "price".to_string()),
        ("min".to_string(), "price".to_string()),
        ("max".to_string(), "price".to_string()),
    ];
    let by_device = aggregate_memtable(
        &mt,
        &["device".to_string()],
        &aggregates,
        &[],
        &[],
        (0, i64::MAX),
        0,
    )
    .expect("aggregate")
    .expect("columns resolve");
    assert_eq!(by_device.groups.len(), 2);
    let group = |id: [u8; 16]| {
        by_device
            .groups
            .iter()
            .find(|(key, _)| key.cells == [GroupCell::Uuid(id)])
            .map(|(_, accums)| accums)
            .expect("group")
    };
    let first = group(a);
    assert_eq!(
        first[0].sum_value().expect("sum"),
        Value::Decimal(dec("0.3000000000000000003"))
    );
    assert_eq!(
        first[1].avg_value().expect("avg"),
        Value::Decimal(dec("0.15000000000000000015"))
    );
    assert_eq!(
        first[2].min(),
        Some(&Value::Decimal(dec("0.1000000000000000001")))
    );
    assert_eq!(
        first[3].max(),
        Some(&Value::Decimal(dec("0.2000000000000000002")))
    );
    assert_eq!(
        group(b)[0].sum_value().expect("sum"),
        Value::Decimal(dec("3.00"))
    );

    let by_price = aggregate_memtable(
        &mt,
        &["price".to_string()],
        &[("count".to_string(), "*".to_string())],
        &[],
        &[],
        (0, i64::MAX),
        0,
    )
    .expect("aggregate")
    .expect("columns resolve");
    assert_eq!(by_price.groups.len(), 3, "1.5 and 1.50 are one group");
    let one_and_a_half = by_price
        .groups
        .iter()
        .find(|(key, _)| key.cells == [GroupCell::decimal(dec("1.5"))])
        .map(|(_, accums)| accums[0].count)
        .expect("1.5 group");
    assert_eq!(one_and_a_half, 2);
}

/// GROUP BY over an integer, a time or a float column keeps NULL apart from a
/// stored `0`, and an aggregate skips the NULL cells. Rejects one group of 3
/// rows under key `0`, `count(n) = 4` and `min(n) = 0`.
///
/// Mutation: drop the `cells.valid().is_some()` arms in
/// `intern_exact_group_columns`, or read `v.values()` in `accumulate_row`.
#[test]
fn a_null_number_groups_apart_from_zero_and_feeds_no_aggregate() {
    use super::super::super::columnar_memtable::{
        ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema, TimeKind,
    };
    use super::super::{GroupCell, aggregate_memtable};
    use nodedb_types::Value;

    let millis = ColumnType::Timestamp(TimeKind::Millis);
    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), millis),
            ("n".into(), ColumnType::Int64),
            ("at".into(), millis),
            ("f".into(), ColumnType::Float64),
            ("m".into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 5],
    };
    let mut mt = ColumnarMemtable::new(schema, ColumnarMemtableConfig::default());
    let null = || ColumnValue::Null;
    let rows = [
        [null(), null(), null(), ColumnValue::Int64(3)],
        [
            ColumnValue::Int64(0),
            ColumnValue::Timestamp(0),
            ColumnValue::Float64(0.0),
            null(),
        ],
        [null(), null(), null(), ColumnValue::Int64(5)],
    ];
    for (i, [n, at, f, m]) in rows.into_iter().enumerate() {
        mt.ingest_row(1, &[ColumnValue::Timestamp(1_000 + i as i64), n, at, f, m])
            .expect("ingest");
    }
    let run = |group_by: &[String], bucket_ms: i64| {
        aggregate_memtable(
            &mt,
            group_by,
            &[
                ("count".to_string(), "*".to_string()),
                ("count".to_string(), "m".to_string()),
                ("min".to_string(), "m".to_string()),
            ],
            &[],
            &[],
            (0, i64::MAX),
            bucket_ms,
        )
        .expect("aggregate")
        .expect("columns resolve")
    };
    for (column, zero) in [
        ("n", GroupCell::Int(0)),
        ("at", GroupCell::Int(0)),
        ("f", GroupCell::float(0.0)),
    ] {
        for bucket_ms in [0, 60_000] {
            let result = run(&[column.to_string()], bucket_ms);
            assert_eq!(result.groups.len(), 2, "GROUP BY {column}, {bucket_ms} ms");
            let group = |cell: GroupCell| {
                result
                    .groups
                    .iter()
                    .find(|(key, _)| key.cells == [cell.clone()])
                    .map(|(_, accums)| accums)
                    .expect("group")
            };
            let nulls = group(GroupCell::Null);
            assert_eq!((nulls[0].count, nulls[1].count), (2, 2));
            assert_eq!(nulls[2].min(), Some(&Value::Integer(3)));
            let zeros = group(zero.clone());
            assert_eq!((zeros[0].count, zeros[1].count), (1, 0));
            assert_eq!(zeros[2].min(), None, "min over only NULL is NULL");
        }
    }
}
