use super::*;
use prost::Message;

#[test]
fn write_request_roundtrip() {
    let req = WriteRequest {
        timeseries: vec![TimeSeries {
            labels: vec![
                Label {
                    name: "__name__".into(),
                    value: "up".into(),
                },
                Label {
                    name: "job".into(),
                    value: "api".into(),
                },
            ],
            samples: vec![Sample {
                value: 1.0,
                timestamp: 1000,
            }],
            exemplars: vec![],
        }],
    };

    let mut buf = Vec::new();
    req.encode(&mut buf).unwrap();
    let decoded = WriteRequest::decode(&buf[..]).unwrap();
    assert_eq!(decoded.timeseries.len(), 1);
    assert_eq!(decoded.timeseries[0].metric_name(), "up");
}

#[test]
fn to_ilp_lines() {
    let ts = TimeSeries {
        labels: vec![
            Label {
                name: "__name__".into(),
                value: "http_requests".into(),
            },
            Label {
                name: "method".into(),
                value: "GET".into(),
            },
        ],
        samples: vec![
            Sample {
                value: 42.0,
                timestamp: 1000,
            },
            Sample {
                value: 43.0,
                timestamp: 2000,
            },
        ],
        exemplars: vec![],
    };
    let series = ts.to_ilp_lines().unwrap();
    let lines = series.lines;
    assert_eq!(lines.len(), 2);
    assert_eq!(series.rejected, 0);
    assert!(lines[0].starts_with("http_requests,method=GET value=42"));
    assert!(lines[0].ends_with("1000000000"));
}

fn series(labels: &[(&str, &str)], samples: &[(f64, i64)]) -> TimeSeries {
    TimeSeries {
        labels: labels
            .iter()
            .map(|(n, v)| Label {
                name: (*n).into(),
                value: (*v).into(),
            })
            .collect(),
        samples: samples
            .iter()
            .map(|&(value, timestamp)| Sample { value, timestamp })
            .collect(),
        exemplars: vec![],
    }
}

#[test]
fn escaped_labels_parse_back_unchanged() {
    let ts = series(
        &[("__name__", "req total"), ("path", "/a b,c=d\\e")],
        &[(1.0, 1000)],
    );
    let lines = ts.to_ilp_lines().unwrap().lines;
    let parsed = crate::engine::timeseries::ilp::parse_batch(&lines[0])
        .unwrap()
        .into_lines();
    assert_eq!(parsed[0].measurement, "req total");
    assert_eq!(parsed[0].tags[0].0, "path");
    assert_eq!(parsed[0].tags[0].1, "/a b,c=d\\e");
}

#[test]
fn non_finite_samples_are_skipped_and_counted() {
    let ts = series(
        &[("__name__", "up")],
        &[
            (1.0, 1000),
            (f64::NAN, 2000),
            (f64::INFINITY, 3000),
            (3.0, 4000),
        ],
    );
    let out = ts.to_ilp_lines().unwrap();
    assert_eq!(out.lines.len(), 2);
    assert_eq!(out.rejected, 2);
}

#[test]
fn empty_label_value_is_left_out() {
    let ts = series(&[("__name__", "up"), ("env", "")], &[(1.0, 1000)]);
    let lines = ts.to_ilp_lines().unwrap().lines;
    assert!(lines[0].starts_with("up value=1 "));
}

#[test]
fn unwritable_series_are_refused() {
    for labels in [
        vec![("job", "api")],
        vec![("__name__", "up"), ("value", "x")],
        vec![("__name__", "up"), ("timestamp", "x")],
        vec![("__name__", "up"), ("job", "a\nb")],
    ] {
        let ts = series(&labels, &[(1.0, 1000)]);
        assert!(ts.to_ilp_lines().is_err(), "{labels:?}");
    }
}

#[test]
fn read_request_roundtrip() {
    let req = ReadRequest {
        queries: vec![Query {
            start_timestamp_ms: 0,
            end_timestamp_ms: 10000,
            matchers: vec![LabelMatcher {
                match_type: MatchType::Eq as i32,
                name: "__name__".into(),
                value: "up".into(),
            }],
        }],
    };

    let mut buf = Vec::new();
    req.encode(&mut buf).unwrap();
    let decoded = ReadRequest::decode(&buf[..]).unwrap();
    assert_eq!(decoded.queries.len(), 1);
    assert_eq!(decoded.queries[0].matchers[0].value, "up");
}
