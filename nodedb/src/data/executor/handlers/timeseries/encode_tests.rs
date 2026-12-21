use super::*;
use crate::engine::timeseries::grouped_scan::{GroupKey, GroupedAggResult};
use nodedb_types::InstantKind;

const BUCKET_MS: i64 = 1_583_402_400_000;

fn one_bucket() -> GroupedAggResult {
    let mut result = GroupedAggResult::new(1);
    result.groups.insert(
        GroupKey {
            bucket: Some(BUCKET_MS),
            cells: Vec::new(),
        },
        vec![Default::default()],
    );
    result
}

fn bucket_cell(bucket_kind: TimeKind) -> rmpv::Value {
    let bytes = encode_grouped_results(
        &one_bucket(),
        &[],
        &[("count".to_string(), "v".to_string())],
        GroupedOutputShape {
            limit: usize::MAX,
            bucket_interval_ms: 60_000,
            sort_keys: &[],
            having: &[],
            output_columns: &[],
        },
        GroupedKeyTypes {
            group_key_kinds: &[],
            aggregate_kinds: &[],
            bucket_kind,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("encode");
    let rmpv::Value::Array(rows) =
        crate::util::bounded_msgpack::read_value(&bytes).expect("decode")
    else {
        panic!("not an array");
    };
    let rmpv::Value::Map(fields) = &rows[0] else {
        panic!("not a map");
    };
    fields
        .iter()
        .find(|(k, _)| k.as_str() == Some("bucket"))
        .map(|(_, v)| v.clone())
        .expect("bucket column")
}

#[test]
fn bucket_over_an_instant_time_key_is_a_typed_instant() {
    assert_eq!(
        bucket_cell(TimeKind::Instant(InstantKind::Naive)),
        rmpv::Value::Ext(
            InstantKind::Naive.ext_type(),
            (BUCKET_MS * 1000).to_be_bytes().to_vec()
        )
    );
}

#[test]
fn bucket_over_a_millis_time_key_is_the_integer_stored() {
    assert_eq!(
        bucket_cell(TimeKind::Millis),
        rmpv::Value::Integer(BUCKET_MS.into())
    );
}

/// The output columns rename, reorder, repeat, and drop the encoded keys.
#[test]
fn output_columns_follow_the_select_list() {
    let row = rmpv::Value::Map(vec![
        (rmpv::Value::from("bucket"), rmpv::Value::from(1)),
        (rmpv::Value::from("host"), rmpv::Value::from("a")),
        (rmpv::Value::from("avg(v)"), rmpv::Value::F64(2.5)),
    ]);
    let output = [
        ("avg(v)".to_string(), "m".to_string()),
        ("bucket".to_string(), "b".to_string()),
        ("avg(v)".to_string(), "again".to_string()),
    ];
    assert_eq!(
        select_output_columns(row.clone(), &output),
        rmpv::Value::Map(vec![
            (rmpv::Value::from("m"), rmpv::Value::F64(2.5)),
            (rmpv::Value::from("b"), rmpv::Value::from(1)),
            (rmpv::Value::from("again"), rmpv::Value::F64(2.5)),
        ])
    );
    assert_eq!(select_output_columns(row.clone(), &[]), row);
}

/// `MIN` over an instant column renders the typed instant the column
/// renders ungrouped. Over an integer column it stays the integer.
#[test]
fn extreme_over_an_instant_column_is_a_typed_instant() {
    let stored = nodedb_types::Value::Integer(BUCKET_MS);
    assert_eq!(
        extreme_value(Some(&stored), TsGroupKeyKind::Instant(InstantKind::Utc)).expect("instant"),
        rmpv::Value::Ext(
            InstantKind::Utc.ext_type(),
            (BUCKET_MS * 1000).to_be_bytes().to_vec()
        )
    );
    assert_eq!(
        extreme_value(Some(&stored), TsGroupKeyKind::Integer).expect("integer"),
        rmpv::Value::Integer(BUCKET_MS.into())
    );
    assert_eq!(
        extreme_value(None, TsGroupKeyKind::Instant(InstantKind::Utc)).expect("null"),
        rmpv::Value::Nil
    );
}

/// Encode one ungrouped row whose accumulators were fed `feed`, and
/// return the aggregate cells by key.
fn aggregate_cells(
    ops: &[&str],
    feed: impl Fn(&mut crate::engine::timeseries::columnar_agg::AggAccum),
) -> Vec<(String, rmpv::Value)> {
    let mut result = GroupedAggResult::new(ops.len());
    let accums = ops
        .iter()
        .map(|_| {
            let mut a = crate::engine::timeseries::columnar_agg::AggAccum::default();
            feed(&mut a);
            a
        })
        .collect();
    result.groups.insert(GroupKey::default(), accums);
    let aggregates: Vec<(String, String)> = ops
        .iter()
        .map(|op| (op.to_string(), "v".to_string()))
        .collect();
    let bytes = encode_grouped_results(
        &result,
        &[],
        &aggregates,
        GroupedOutputShape {
            limit: usize::MAX,
            bucket_interval_ms: 0,
            sort_keys: &[],
            having: &[],
            output_columns: &[],
        },
        GroupedKeyTypes {
            group_key_kinds: &[],
            aggregate_kinds: &[],
            bucket_kind: TimeKind::Millis,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("encode");
    let rmpv::Value::Array(rows) =
        crate::util::bounded_msgpack::read_value(&bytes).expect("decode")
    else {
        panic!("not an array");
    };
    let rmpv::Value::Map(fields) = &rows[0] else {
        panic!("not a map");
    };
    fields
        .iter()
        .map(|(k, v)| (k.as_str().unwrap_or_default().to_string(), v.clone()))
        .collect()
}

fn cell<'a>(cells: &'a [(String, rmpv::Value)], key: &str) -> &'a rmpv::Value {
    &cells
        .iter()
        .find(|(k, _)| k == key)
        .expect("aggregate cell")
        .1
}

#[test]
fn integer_sum_min_max_first_last_stay_exact() {
    const ABOVE: i64 = 9_007_199_254_740_993;
    const AT: i64 = 9_007_199_254_740_992;
    let ops = ["sum", "min", "max", "first", "last", "avg"];
    let cells = aggregate_cells(&ops, |a| {
        a.feed_int(ABOVE);
        a.feed_int(AT);
    });
    assert_eq!(
        *cell(&cells, "sum(v)"),
        rmpv::Value::Integer((ABOVE + AT).into())
    );
    assert_eq!(*cell(&cells, "min(v)"), rmpv::Value::Integer(AT.into()));
    assert_eq!(*cell(&cells, "max(v)"), rmpv::Value::Integer(ABOVE.into()));
    assert_eq!(
        *cell(&cells, "first(v)"),
        rmpv::Value::Integer(ABOVE.into())
    );
    assert_eq!(*cell(&cells, "last(v)"), rmpv::Value::Integer(AT.into()));
    // PostgreSQL: avg over these bigints is numeric 9007199254740992.5000.
    // It is the decimal ext, and its JSON is that text, scale kept.
    let rmpv::Value::Ext(ext_type, payload) = cell(&cells, "avg(v)") else {
        panic!("avg is the decimal ext");
    };
    assert_eq!(
        nodedb_types::json_msgpack::scalar_from_ext(*ext_type, payload),
        Some(nodedb_types::Value::Decimal(
            "9007199254740992.5000".parse().expect("decimal")
        ))
    );
    let mut avg = vec![0xD8, *ext_type as u8];
    avg.extend_from_slice(payload);
    assert_eq!(
        nodedb_types::msgpack_to_json_string(&avg).expect("json"),
        r#""9007199254740992.5000""#
    );
}

#[test]
fn nanosecond_timestamps_and_sum_past_i64() {
    let ops = ["sum", "min", "max"];
    let cells = aggregate_cells(&ops, |a| {
        a.feed_int(1_700_000_000_000_000_002);
        a.feed_int(1_700_000_000_000_000_001);
        a.feed_int(i64::MAX);
    });
    // A sum past `i64` that fits `u64` is that exact integer, as
    // `value_to_msgpack` writes it.
    let want = 3_400_000_000_000_000_003_u64 + i64::MAX as u64;
    assert_eq!(*cell(&cells, "sum(v)"), rmpv::Value::Integer(want.into()));
    assert_eq!(
        *cell(&cells, "min(v)"),
        rmpv::Value::Integer(1_700_000_000_000_000_001_i64.into())
    );
    assert_eq!(
        *cell(&cells, "max(v)"),
        rmpv::Value::Integer(i64::MAX.into())
    );
}

#[test]
fn mixed_int_float_and_nan_extremes() {
    let ops = ["sum", "min", "max"];
    let cells = aggregate_cells(&ops, |a| {
        a.feed(f64::NAN);
        a.feed_int(2);
        a.feed(0.5);
    });
    assert!(matches!(cell(&cells, "sum(v)"), rmpv::Value::F64(f) if f.is_nan()));
    // NaN sorts above every number, as in PostgreSQL, so it is the max.
    assert_eq!(*cell(&cells, "min(v)"), rmpv::Value::F64(0.5));
    assert!(matches!(cell(&cells, "max(v)"), rmpv::Value::F64(f) if f.is_nan()));

    let cells = aggregate_cells(&ops, |a| {
        a.feed_int(2);
        a.feed(0.5);
    });
    assert_eq!(*cell(&cells, "sum(v)"), rmpv::Value::F64(2.5));
}

#[test]
fn partial_merge_keeps_integer_sum_exact() {
    use crate::engine::timeseries::columnar_agg::AggAccum;
    let mut a = AggAccum::default();
    a.feed_int(9_007_199_254_740_993);
    let mut b = AggAccum::default();
    b.feed_int(9_007_199_254_740_992);
    b.feed_int(1);
    a.merge(&b);
    assert_eq!(
        a.sum_value().unwrap(),
        nodedb_types::Value::Integer(18_014_398_509_481_986)
    );
    assert_eq!(a.min(), Some(&nodedb_types::Value::Integer(1)));
    assert_eq!(
        a.max(),
        Some(&nodedb_types::Value::Integer(9_007_199_254_740_993))
    );
    assert_eq!(a.last(), Some(&nodedb_types::Value::Integer(1)));
}

#[test]
fn an_instant_group_key_is_a_typed_instant() {
    let cell = group_key_value(
        Some(&GroupCell::Int(BUCKET_MS)),
        TsGroupKeyKind::Instant(InstantKind::Utc),
    )
    .expect("group key");
    assert_eq!(
        cell,
        rmpv::Value::Ext(
            InstantKind::Utc.ext_type(),
            (BUCKET_MS * 1000).to_be_bytes().to_vec()
        )
    );
}

/// An empty-string symbol group renders `''`; a NULL symbol group
/// renders NULL.
#[test]
fn empty_and_null_symbol_keys_differ() {
    assert_eq!(
        group_key_value(Some(&GroupCell::Text(String::new())), TsGroupKeyKind::Text)
            .expect("empty"),
        rmpv::Value::String("".into())
    );
    assert_eq!(
        group_key_value(Some(&GroupCell::Null), TsGroupKeyKind::Text).expect("null"),
        rmpv::Value::Nil
    );
}

/// End to end through the grouped scan: a row stored before the `host`
/// column existed holds the NULL symbol, a later row holds `''`, and a
/// third ingests an explicit NULL. NULL and `''` are two groups,
/// rendered NULL and `''`.
#[test]
fn grouped_scan_keeps_null_and_empty_symbol_groups_apart() {
    use crate::engine::timeseries::columnar_memtable::{
        ColumnType, ColumnValue, ColumnarMemtable, ColumnarMemtableConfig, ColumnarSchema,
    };
    use crate::engine::timeseries::grouped_scan::aggregate_memtable;

    let mut mt = ColumnarMemtable::new(
        ColumnarSchema {
            columns: vec![
                ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
                ("v".into(), ColumnType::Float64),
            ],
            timestamp_idx: 0,
            codecs: vec![nodedb_codec::ColumnCodec::Auto; 2],
        },
        ColumnarMemtableConfig::default(),
    );
    mt.ingest_row(
        0,
        &[ColumnValue::Timestamp(1_000), ColumnValue::Float64(1.0)],
    )
    .expect("row before the column");
    mt.add_column("host".into(), ColumnType::Symbol);
    mt.ingest_row(
        0,
        &[
            ColumnValue::Timestamp(2_000),
            ColumnValue::Float64(2.0),
            ColumnValue::Symbol(String::new()),
        ],
    )
    .expect("row with an empty host");
    mt.ingest_row(
        0,
        &[
            ColumnValue::Timestamp(3_000),
            ColumnValue::Float64(3.0),
            ColumnValue::Null,
        ],
    )
    .expect("row with a NULL host");

    let result = aggregate_memtable(
        &mt,
        &["host".to_string()],
        &[("count".to_string(), "*".to_string())],
        &[],
        &[],
        (i64::MIN, i64::MAX),
        0,
    )
    .expect("aggregate")
    .expect("groups");
    assert_eq!(result.groups.len(), 2, "NULL and '' are separate groups");

    let bytes = encode_grouped_results(
        &result,
        &["host".to_string()],
        &[("count".to_string(), "*".to_string())],
        GroupedOutputShape {
            limit: usize::MAX,
            bucket_interval_ms: 0,
            sort_keys: &[],
            having: &[],
            output_columns: &[],
        },
        GroupedKeyTypes {
            group_key_kinds: &[TsGroupKeyKind::Text],
            aggregate_kinds: &[TsGroupKeyKind::Text],
            bucket_kind: TimeKind::Millis,
        },
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("encode");
    let rmpv::Value::Array(rows) =
        crate::util::bounded_msgpack::read_value(&bytes).expect("decode")
    else {
        panic!("not an array");
    };
    let mut hosts: Vec<rmpv::Value> = rows
        .iter()
        .map(|row| {
            let rmpv::Value::Map(fields) = row else {
                panic!("not a map");
            };
            fields
                .iter()
                .find(|(k, _)| k.as_str() == Some("host"))
                .map(|(_, v)| v.clone())
                .expect("host column")
        })
        .collect();
    hosts.sort_by_key(|v| v.is_nil());
    assert_eq!(
        hosts,
        vec![rmpv::Value::String("".into()), rmpv::Value::Nil]
    );
}
