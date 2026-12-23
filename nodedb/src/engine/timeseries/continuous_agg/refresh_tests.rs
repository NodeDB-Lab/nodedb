use nodedb_types::columnar::schema::TS_SYSTEM;

use super::*;
use crate::engine::timeseries::continuous_agg::test_support::{T0, exact_def};

/// Each bucket records the newest `_ts_system` ordinal of the rows it
/// folds, and a merge keeps the newer of two.
#[test]
fn a_bucket_records_its_newest_row_ordinal() {
    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("v".into(), ColumnType::Int64),
            (TS_SYSTEM.into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let columns = vec![
        ColumnData::Timestamp(vec![T0, T0 + 1_000, T0 + 3_600_000].into()),
        ColumnData::Int64(vec![1, 2, 3].into()),
        ColumnData::Int64(vec![10, 30, 20].into()),
    ];
    let dicts = HashMap::new();
    let src = RefreshSource {
        schema: &schema,
        columns: &columns,
        symbol_dicts: &dicts,
        row_count: 3,
    };
    let result = refresh_rows(&exact_def("t", "s", "1m"), &src);
    let mut ordinals: Vec<(i64, i64)> = result
        .delta
        .values()
        .map(|bucket| (bucket.bucket_ts, bucket.max_ordinal))
        .collect();
    ordinals.sort_unstable();
    assert_eq!(
        ordinals.iter().map(|(_, o)| *o).collect::<Vec<_>>(),
        vec![30, 20]
    );

    let mut first =
        PartialAggregate::new(0, Vec::new(), &ColumnLayout::of(&exact_def("t", "s", "1m")));
    let mut second =
        PartialAggregate::new(0, Vec::new(), &ColumnLayout::of(&exact_def("t", "s", "1m")));
    first.max_ordinal = 5;
    second.max_ordinal = 9;
    first.merge(&second);
    assert_eq!(first.max_ordinal, 9);
}

#[test]
fn refresh_count_distinct_supports_symbol_dict_uuid_and_bool_and_null_buckets() {
    use crate::engine::timeseries::continuous_agg::definition::{
        AggFunction, AggregateExpr, RefreshPolicy,
    };
    use nodedb_types::Value;

    let schema = ColumnarSchema {
        columns: vec![
            ("ts".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("tag".into(), ColumnType::Text),
            ("uid".into(), ColumnType::Uuid),
            ("ok".into(), ColumnType::Bool),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 5],
    };
    let mut sym = SymbolDictionary::new();
    let s_a = sym.resolve("a", 10).expect("s_a");
    let s_b = sym.resolve("b", 10).expect("s_b");

    let u1 = [1u8; 16];
    let u2 = [2u8; 16];

    let columns = vec![
        ColumnData::Timestamp(
            vec![
                T0,
                T0 + 1_000,
                T0 + 2_000,
                T0 + 3_000,
                // Second bucket: all NULLs -> distinct counts must be 0.
                T0 + 60_000,
            ]
            .into(),
        ),
        ColumnData::Symbol(vec![s_a, s_b, s_a, u32::MAX, u32::MAX]),
        ColumnData::DictEncoded {
            ids: vec![0, 1, 0, 0, 0],
            dictionary: vec!["red".into(), "blue".into()],
            reverse: HashMap::from([("red".into(), 0), ("blue".into(), 1)]),
            valid: vec![true, true, false, true, false],
        },
        ColumnData::Uuid(vec![Some(u1), Some(u1), Some(u2), None, None]),
        ColumnData::Bool(vec![Some(true), Some(false), Some(true), None, None]),
    ];
    let dicts = HashMap::from([(1usize, sym)]);
    let src = RefreshSource {
        schema: &schema,
        columns: &columns,
        symbol_dicts: &dicts,
        row_count: 5,
    };

    let def = ContinuousAggregateDef {
        database_id: 0,
        name: "c".into(),
        source: "s".into(),
        bucket_interval: "1m".into(),
        bucket_interval_ms: 60_000,
        group_by: Vec::new(),
        aggregates: vec![
            AggregateExpr {
                function: AggFunction::CountDistinct,
                source_column: "host".into(),
                output_column: "d_host".into(),
            },
            AggregateExpr {
                function: AggFunction::CountDistinct,
                source_column: "tag".into(),
                output_column: "d_tag".into(),
            },
            AggregateExpr {
                function: AggFunction::CountDistinct,
                source_column: "uid".into(),
                output_column: "d_uid".into(),
            },
            AggregateExpr {
                function: AggFunction::CountDistinct,
                source_column: "ok".into(),
                output_column: "d_ok".into(),
            },
        ],
        refresh_policy: RefreshPolicy::OnFlush,
        retention_period_ms: 0,
        stale: false,
        incarnation: Default::default(),
    };

    let res = refresh_rows(&def, &src);
    let layout = ColumnLayout::of(&def);
    let b0 = res.delta.get(&(T0, Vec::new())).expect("first bucket");
    let b1 = res
        .delta
        .get(&(T0 + 60_000, Vec::new()))
        .expect("second bucket");

    for (i, expected) in [2i64, 2, 2, 2].into_iter().enumerate() {
        assert_eq!(
            b0.finalize(&def.aggregates[i], &layout).unwrap(),
            Value::Integer(expected),
            "col {i}"
        );
        assert_eq!(
            b1.finalize(&def.aggregates[i], &layout).unwrap(),
            Value::Integer(0),
            "all-NULL bucket col {i} must return 0"
        );
    }
}

/// A NULL number, float or time cell feeds no part of an aggregate, and the
/// GROUP BY key of a NULL cell is NULL. Rejects `min(n) = 0` and a key
/// `Int(0)`.
///
/// Mutation: read `v.values().get(row)` in `refresh_rows_where`.
#[test]
fn null_number_cells_feed_no_aggregate_and_key_as_null() {
    use crate::engine::timeseries::columnar_memtable::Cells;

    let schema = ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("v".into(), ColumnType::Int64),
            ("site".into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: vec![nodedb_codec::ColumnCodec::Auto; 3],
    };
    let mut values = Cells::from(vec![4]);
    values.push(None);
    let columns = vec![
        ColumnData::Timestamp(vec![T0, T0 + 1].into()),
        ColumnData::Int64(values),
        ColumnData::Int64(Cells::nulls(2)),
    ];
    let dicts = HashMap::new();
    let src = RefreshSource {
        schema: &schema,
        columns: &columns,
        symbol_dicts: &dicts,
        row_count: 2,
    };
    let mut def = exact_def("t", "s", "1m");
    def.group_by = vec!["site".into()];
    let result = refresh_rows(&def, &src);
    let bucket = result
        .delta
        .get(&(T0, vec![GroupCell::Null]))
        .expect("the NULL group");
    assert_eq!(bucket.count, 2);
    assert_eq!(bucket.columns[0].sum.count(), 1);
    assert_eq!(bucket.columns[0].min, Some(nodedb_types::Value::Integer(4)));
}
