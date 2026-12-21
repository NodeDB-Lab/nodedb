use super::*;
use crate::control::promql::LabelMatchOp;

fn metric() -> MetricCollection {
    MetricCollection {
        name: "up".into(),
        time_key: "timestamp".into(),
        tiering: None,
    }
}

fn row(cells: &[(&str, rmpv::Value)]) -> rmpv::Value {
    rmpv::Value::Map(
        cells
            .iter()
            .map(|(k, v)| (rmpv::Value::String((*k).into()), v.clone()))
            .collect(),
    )
}

fn sample_row(ts: i64, job: &str, value: f64) -> rmpv::Value {
    row(&[
        ("timestamp", rmpv::Value::Integer(ts.into())),
        ("job", rmpv::Value::String(job.into())),
        ("value", rmpv::Value::F64(value)),
    ])
}

#[test]
fn rows_group_by_label_set_sorted_and_unique() {
    let rows = vec![
        sample_row(3000, "api", 3.0),
        sample_row(1000, "api", 1.0),
        sample_row(3000, "api", 3.0),
        sample_row(2000, "web", 7.0),
    ];
    let series = group_rows(&metric(), rows, &[]).unwrap();
    assert_eq!(series.len(), 2);
    let api = &series[0];
    assert_eq!(api.labels.get("job").map(String::as_str), Some("api"));
    assert_eq!(api.labels.get("__name__").map(String::as_str), Some("up"));
    let ts: Vec<i64> = api.samples.iter().map(|s| s.timestamp_ms).collect();
    assert_eq!(ts, vec![1000, 3000]);
}

#[test]
fn null_value_and_empty_label_are_skipped() {
    let rows = vec![
        row(&[
            ("timestamp", rmpv::Value::Integer(1000.into())),
            ("job", rmpv::Value::String("".into())),
            ("value", rmpv::Value::F64(1.0)),
        ]),
        row(&[
            ("timestamp", rmpv::Value::Integer(2000.into())),
            ("value", rmpv::Value::Nil),
        ]),
    ];
    let series = group_rows(&metric(), rows, &[]).unwrap();
    assert_eq!(series.len(), 1);
    assert!(!series[0].labels.contains_key("job"));
    assert_eq!(series[0].samples.len(), 1);
}

#[test]
fn matchers_apply_after_the_scan() {
    let rows = vec![sample_row(1000, "api", 1.0), sample_row(1000, "web", 2.0)];
    let m = LabelMatcher::new("job".into(), LabelMatchOp::NotEqual, "api".into()).unwrap();
    let series = group_rows(&metric(), rows, &[m]).unwrap();
    assert_eq!(series.len(), 1);
    assert_eq!(series[0].labels.get("job").map(String::as_str), Some("web"));
}

#[test]
fn instant_ext_time_key_decodes_to_millis() {
    let millis: i64 = 1_700_000_000_123;
    let ext = rmpv::Value::Ext(
        nodedb_types::InstantKind::Naive.ext_type(),
        (millis * 1000).to_be_bytes().to_vec(),
    );
    let rows = vec![row(&[("timestamp", ext), ("value", rmpv::Value::F64(1.0))])];
    let series = group_rows(&metric(), rows, &[]).unwrap();
    assert_eq!(series[0].samples[0].timestamp_ms, millis);
}

#[test]
fn non_numeric_value_is_an_error() {
    let rows = vec![row(&[
        ("timestamp", rmpv::Value::Integer(1000.into())),
        ("value", rmpv::Value::String("x".into())),
    ])];
    assert!(group_rows(&metric(), rows, &[]).is_err());
}

#[test]
fn decode_rows_reads_an_array_of_maps() {
    let array = rmpv::Value::Array(vec![sample_row(1000, "api", 1.0)]);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &array).unwrap();
    assert_eq!(decode_rows("up", &buf).unwrap().len(), 1);
    assert!(decode_rows("up", &[]).unwrap().is_empty());
    buf.push(0xc0);
    assert!(decode_rows("up", &buf).is_err());
}
