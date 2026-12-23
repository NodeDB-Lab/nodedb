use super::*;
use crate::engine::timeseries::columnar_memtable::{ColumnData, ColumnarMemtableConfig, TimeKind};
use crate::engine::timeseries::ilp::parse_batch;
use nodedb_types::timeseries::SeriesKey;

fn default_config() -> ColumnarMemtableConfig {
    ColumnarMemtableConfig {
        max_memory_bytes: 10 * 1024 * 1024,
        hard_memory_limit: 20 * 1024 * 1024,
        max_tag_cardinality: 10_000,
    }
}

#[test]
fn infer_schema_from_ilp() {
    let input = "cpu,host=a,dc=us value=0.64,count=100i 1000000000\n\
                 cpu,host=b,dc=eu value=0.55,count=200i 2000000000";
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    // timestamp + 2 tags + 2 fields = 5 columns.
    assert_eq!(schema.columns.len(), 5);
    assert_eq!(
        schema.columns[0],
        ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis))
    );
    assert_eq!(schema.columns[1].1, ColumnType::Symbol); // host
    assert_eq!(schema.columns[2].1, ColumnType::Symbol); // dc
    assert_eq!(schema.columns[3].1, ColumnType::Float64); // value
    assert_eq!(schema.columns[4].1, ColumnType::Int64); // count
}

/// An unsigned field past `i64::MAX` is refused by an `Int64` column
/// instead of wrapping to a negative number. One in range is stored.
#[test]
fn unsigned_field_past_i64_max_is_refused_not_wrapped() {
    let schema = infer_schema(
        &parse_batch("m count=1i 1000000000")
            .expect("valid ILP batch")
            .into_lines(),
    );
    let lines = parse_batch(
        "m count=18446744073709551615u 1000000000\n\
         m count=9223372036854775807u 2000000000",
    )
    .expect("valid ILP batch")
    .into_lines();
    let conflict = line_type_conflict(&schema, &lines[0]).expect("out of range");
    assert!(conflict.contains("18446744073709551615"), "{conflict}");
    assert_eq!(line_type_conflict(&schema, &lines[1]), None);

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();
    assert_eq!(
        ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0),
        (1, 1)
    );
}

/// A plain collection's batch stores its ordinal in `_ts_system` and
/// leaves every other column to the line, so no valid-time default
/// appears.
#[test]
fn a_plain_batch_stamps_only_the_system_column() {
    let lines = parse_batch("temp,sensor=s1 reading=22.5 1500000000000000")
        .expect("valid ILP batch")
        .into_lines();
    let mut schema = infer_schema(&lines);
    super::super::ilp_schema::ensure_system_column(&mut schema);
    super::super::ilp_schema::ensure_system_column(&mut schema);
    assert_eq!(
        schema
            .columns
            .iter()
            .filter(|(n, _)| n == "_ts_system")
            .count(),
        1,
        "the system column is added once"
    );
    let sys_idx = schema.ts_system_idx().expect("system column");
    let stamp = Some(RowStamp {
        system_ordinal: 7_000_000_123,
        bitemporal: false,
    });
    let (_, values) = line_row(&schema, &lines[0], 0, stamp).expect("row");
    assert_eq!(values[sys_idx], ColumnValue::Int64(7_000_000_123));
}

#[test]
fn bitemporal_ingest_stamps_reserved_columns() {
    // Late-arriving IoT backfill: an ILP line with a user-provided
    // `_ts_valid_from` reflecting when the measurement was taken, but
    // the server stamps `_ts_system` at ingest time. A subsequent
    // `AS OF SYSTEM TIME` query before `system_now` must exclude the
    // row; an `AS OF VALID TIME` query at the event time must find it.
    let input = "temp,sensor=s1 reading=22.5,_ts_valid_from=1000i,_ts_valid_until=2000i \
                 1500000000000000";
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();

    let mut schema = infer_schema(&lines);
    ensure_bitemporal_columns(&mut schema);
    // All three reserved columns must be present; `_ts_valid_from`
    // and `_ts_valid_until` may come from the line's field set (via
    // `infer_schema`) instead of being appended by
    // `ensure_bitemporal_columns`, so we check set-membership rather
    // than fixed tail-order.
    for name in ["_ts_system", "_ts_valid_from", "_ts_valid_until"] {
        assert!(
            schema.columns.iter().any(|(n, _)| n == name),
            "missing reserved column {name}"
        );
    }

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();
    let stamps = Some(RowStamp {
        system_ordinal: 5_000,
        bitemporal: true,
    });
    let outcome = ingest_batch_with_lvc(IngestBatchArgs {
        memtable: &mut mt,
        database_id: DatabaseId::DEFAULT,
        lines: &lines,
        catalog: &mut catalog,
        default_timestamp_ms: 0,
        lvc: None,
        stamp: stamps,
        collect_row_indices: true,
    });
    assert_eq!((outcome.accepted, outcome.rejected), (1, 0));
    assert_eq!(
        outcome.accepted_row_indices,
        vec![0],
        "the single accepted row must be reported at memtable row 0"
    );

    // Inspect the memtable row to verify the three reserved slots
    // carry the expected stamps.
    let schema = mt.schema().clone();
    let sys_idx = schema
        .columns
        .iter()
        .position(|(n, _)| n == "_ts_system")
        .unwrap();
    let vf_idx = schema
        .columns
        .iter()
        .position(|(n, _)| n == "_ts_valid_from")
        .unwrap();
    let vu_idx = schema
        .columns
        .iter()
        .position(|(n, _)| n == "_ts_valid_until")
        .unwrap();
    let rows: Vec<Vec<i64>> = (0..mt.row_count() as usize)
        .map(|r| {
            [sys_idx, vf_idx, vu_idx]
                .iter()
                .map(|&c| {
                    let col = mt.column(c);
                    if let ColumnData::Int64(vals) = col {
                        vals.values()[r]
                    } else {
                        panic!("expected Int64 column at idx {c}")
                    }
                })
                .collect()
        })
        .collect();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0], vec![5_000, 1_000, 2_000]);
}

#[test]
fn ingest_ilp_batch() {
    let input = "cpu,host=server01 usage=0.64 1434055562000000000\n\
                 cpu,host=server02 usage=0.55 1434055563000000000\n\
                 cpu,host=server01 usage=0.72 1434055564000000000";
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();

    let (accepted, rejected) = ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);
    assert_eq!(accepted, 3);
    assert_eq!(rejected, 0);
    assert_eq!(mt.row_count(), 3);
    assert_eq!(catalog.len(), 2); // server01 and server02
}

#[test]
fn ingest_resolves_series_through_the_catalog() {
    // Ingest must take its SeriesId from the catalog, so a hash collision is
    // rehashed away instead of folding two series' row counts and last
    // values into one. The uncontended case is the natural hash.
    let input = "cpu,host=server01 usage=0.64 1434055562000000000\n\
                 cpu,host=server02 usage=0.55 1434055563000000000";
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();
    ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);

    let s1 = SeriesKey::new("cpu", vec![("host".into(), "server01".into())]);
    let s2 = SeriesKey::new("cpu", vec![("host".into(), "server02".into())]);
    assert_eq!(catalog.get(s1.to_series_id(0)), Some(&s1));
    assert_eq!(catalog.get(s2.to_series_id(0)), Some(&s2));

    // A second batch reuses the registrations rather than re-minting IDs.
    ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);
    assert_eq!(catalog.len(), 2);
}

#[test]
fn timestamp_ns_to_ms_conversion() {
    let input = "temp value=22.5 1704067200000000000"; // 2024-01-01 00:00:00 UTC in ns
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();
    ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);

    let ts = mt.column(0).as_timestamps().values()[0];
    assert_eq!(ts, 1_704_067_200_000); // ms
}

#[test]
fn missing_timestamp_uses_default() {
    let input = "temp value=22.5"; // no timestamp
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();
    let default_ts = 9999;
    ingest_batch(
        &mut mt,
        DatabaseId::DEFAULT,
        &lines,
        &mut catalog,
        default_ts,
    );

    let ts = mt.column(0).as_timestamps().values()[0];
    assert_eq!(ts, 9999);
}

#[test]
fn mixed_field_types() {
    let input = "sensor temp=72.5,humidity=45i,active=true 1000000000";
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    let mut mt = ColumnarMemtable::new(schema, default_config());
    let mut catalog = SeriesCatalog::new();
    ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);
    assert_eq!(mt.row_count(), 1);
}

#[test]
fn string_fields_stored_as_text() {
    let input = r#"dns,client=10.0.0.1 qname="bigquery.googleapis.com",elapsed_ms=12.5 1000000000"#; // gitleaks:allow
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);

    // qname is a text field: not Float64, and not a Symbol dimension.
    let qname_col = schema.columns.iter().find(|(n, _)| n == "qname").unwrap();
    assert_eq!(qname_col.1, ColumnType::Text);
    let client_col = schema.columns.iter().find(|(n, _)| n == "client").unwrap();
    assert_eq!(client_col.1, ColumnType::Symbol);

    // Ingest and verify the string value is recoverable.
    let mut mt = ColumnarMemtable::new(schema.clone(), default_config());
    let mut catalog = SeriesCatalog::new();
    ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);
    assert_eq!(mt.row_count(), 1);

    // Find qname column index and resolve symbol.
    let col_idx = schema
        .columns
        .iter()
        .position(|(n, _)| n == "qname")
        .unwrap();
    let col_data = mt.column(col_idx);
    if let crate::engine::timeseries::columnar_memtable::ColumnData::Symbol(ids) = col_data {
        let dict = mt.symbol_dict(col_idx).unwrap();
        let resolved = dict.get(ids[0]).unwrap();
        assert_eq!(resolved, "bigquery.googleapis.com");
    } else {
        panic!("expected Symbol column data for qname");
    }
}

/// A string field is not a series dimension. A thousand distinct field
/// values over one tag value give one series, and the field column is
/// not held to the tag cardinality cap.
#[test]
fn distinct_string_field_values_share_one_series() {
    let input: String = (0..1000)
        .map(|i| {
            let ts_ns = 1_000_000 * (i + 1);
            format!("log,host=a msg=\"request {i}\",value={i}i {ts_ns}\n")
        })
        .collect();
    let lines = parse_batch(&input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);
    let msg_col = schema.columns.iter().find(|(n, _)| n == "msg").unwrap();
    assert_eq!(msg_col.1, ColumnType::Text);

    let mut mt = ColumnarMemtable::new(
        schema,
        ColumnarMemtableConfig {
            max_memory_bytes: 10 * 1024 * 1024,
            hard_memory_limit: 20 * 1024 * 1024,
            max_tag_cardinality: 10,
        },
    );
    let mut catalog = SeriesCatalog::new();
    ingest_batch(&mut mt, DatabaseId::DEFAULT, &lines, &mut catalog, 0);

    assert_eq!(mt.row_count(), 1000, "no row hits the tag cap");
    assert_eq!(mt.series_count(), 1, "one tag value is one series");
    assert_eq!(catalog.entries().count(), 1, "the catalog holds one series");
}

/// A rejected row reports WHY, not just that it happened.
///
/// The reason is what lets a caller that cannot tolerate a partial batch —
/// a projecting ingest, whose row set has nowhere to carry a `rejected`
/// count — fail with something actionable instead of silently returning
/// fewer rows than were submitted.
#[test]
fn a_rejected_row_records_its_reason_and_is_not_counted_as_accepted() {
    // One tag value, and a dictionary that admits none of them: the
    // cardinality ceiling is the reachable rejection that does not depend
    // on a malformed line.
    let input = "cpu,host=a value=1.0 1000000000\n";
    let lines = parse_batch(input).expect("valid ILP batch").into_lines();
    let schema = infer_schema(&lines);
    let mut mt = ColumnarMemtable::new(
        schema,
        ColumnarMemtableConfig {
            max_memory_bytes: 10 * 1024 * 1024,
            hard_memory_limit: 20 * 1024 * 1024,
            max_tag_cardinality: 0,
        },
    );
    let mut catalog = SeriesCatalog::new();

    let outcome = ingest_batch_with_lvc(IngestBatchArgs {
        memtable: &mut mt,
        database_id: DatabaseId::DEFAULT,
        lines: &lines,
        catalog: &mut catalog,
        default_timestamp_ms: 0,
        lvc: None,
        stamp: None,
        collect_row_indices: true,
    });

    assert_eq!(
        (outcome.accepted, outcome.rejected),
        (0, 1),
        "the row must be rejected, not quietly accepted"
    );
    assert!(
        outcome.accepted_row_indices.is_empty(),
        "a rejected row must not be reported as stored: {:?}",
        outcome.accepted_row_indices
    );
    let reason = outcome
        .first_rejection
        .expect("a rejection must carry its reason");
    assert!(
        reason.contains("cardinality"),
        "the reason must name the rule that was broken; got {reason}"
    );
}

/// A symbol column the line does not name is NULL. An empty string the
/// line names is the value `''`.
#[test]
fn an_unnamed_symbol_is_null_and_an_empty_one_is_a_value() {
    let schema = super::super::columnar_memtable::ColumnarSchema {
        columns: vec![
            ("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis)),
            ("host".into(), ColumnType::Symbol),
            ("note".into(), ColumnType::Symbol),
            ("value".into(), ColumnType::Float64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    };
    let parsed = parse_batch("cpu note=\"\",value=1.5 1000000000")
        .expect("parse line")
        .into_lines();
    let line = parsed.first().expect("one line");
    let (_, values) = line_row(&schema, line, 0, None).expect("row");
    assert_eq!(values[1], ColumnValue::Null, "absent tag is NULL");
    assert_eq!(
        values[2],
        ColumnValue::Symbol(String::new()),
        "'' is a value"
    );
}

fn typed_schema() -> super::super::columnar_memtable::ColumnarSchema {
    let millis = ColumnType::Timestamp(TimeKind::Millis);
    super::super::columnar_memtable::ColumnarSchema {
        columns: vec![
            ("timestamp".into(), millis),
            ("n".into(), ColumnType::Int64),
            ("f".into(), ColumnType::Float64),
            ("at".into(), millis),
            ("_ts_system".into(), ColumnType::Int64),
        ],
        timestamp_idx: 0,
        codecs: Vec::new(),
    }
}

/// A number or time column the line does not name is NULL, and a `0` the line
/// names is a value. Rejects `Int64(0)`, `Float64(NaN)` and `Timestamp(0)` for
/// the unnamed columns. An engine column with no stamp holds `0`.
///
/// Mutation: end `find_field_i64` with `.unwrap_or(0)` in `line_row`.
#[test]
fn an_unnamed_number_column_is_null_and_a_named_zero_is_a_value() {
    let schema = typed_schema();
    let parsed = parse_batch("cpu other=1i 1000000000\ncpu n=0i,f=0,at=0i 2000000000")
        .expect("parse")
        .into_lines();
    let (_, unnamed) = line_row(&schema, &parsed[0], 0, None).expect("row");
    assert_eq!(
        unnamed[1..],
        [
            ColumnValue::Null,
            ColumnValue::Null,
            ColumnValue::Null,
            ColumnValue::Int64(0)
        ]
    );
    let (_, zeros) = line_row(&schema, &parsed[1], 0, None).expect("row");
    assert_eq!(
        zeros[1..4],
        [
            ColumnValue::Int64(0),
            ColumnValue::Float64(0.0),
            ColumnValue::Timestamp(0)
        ]
    );
}

/// A time column refuses a boolean, a tag, and a string that is no datetime.
/// Rejects a stored cell: neither NULL nor 1970-01-01 is what the line says.
///
/// Mutation: answer `true` for `ColumnType::Timestamp` in
/// `line_type_conflict`.
#[test]
fn a_field_that_is_no_time_conflicts_with_a_time_column() {
    let schema = typed_schema();
    let parsed = parse_batch(
        "cpu at=t 1000000000\ncpu at=\"soon\" 1000000000\ncpu at=\"2026-01-02T03:04:05Z\" 1000000000",
    )
    .expect("parse")
    .into_lines();
    assert!(line_type_conflict(&schema, &parsed[0]).is_some());
    assert!(line_type_conflict(&schema, &parsed[1]).is_some());
    let tagged = parse_batch("cpu,at=5 n=1i 1000000000")
        .expect("parse")
        .into_lines();
    assert!(line_type_conflict(&schema, &tagged[0]).is_some());
    assert_eq!(line_type_conflict(&schema, &parsed[2]), None);
}
