use super::*;
use crate::engine::timeseries::ilp::parse_batch;

fn gauge(name: &str) -> proto::Metric {
    proto::Metric {
        name: name.to_string(),
        data: Some(proto::metric::Data::Gauge(proto::Gauge {
            data_points: vec![proto::NumberDataPoint {
                time_unix_nano: 7,
                value: Some(proto::number_data_point::Value::AsDouble(1.5)),
                ..Default::default()
            }],
        })),
        ..Default::default()
    }
}

#[test]
fn a_measurement_with_ilp_delimiters_round_trips() {
    let name = r"http requests,total\x";
    let lines = metric_to_ilp(&gauge(name), &[("host".into(), "a".into())]);
    assert_eq!(lines.len(), 1);
    let batch = lines.join("\n");
    let parsed = parse_batch(&batch).expect("escaped measurement parses");
    assert_eq!(parsed.lines().len(), 1);
    assert_eq!(parsed.lines()[0].measurement, name);
    assert_eq!(parsed.lines()[0].tags.len(), 1);
}

#[test]
fn a_measurement_ilp_cannot_carry_yields_no_lines() {
    for name in ["", "cpu\nother value=1 1", "cpu\r", "#cpu", "\t#cpu", "\t"] {
        assert!(
            metric_to_ilp(&gauge(name), &[]).is_empty(),
            "{name:?} must yield no lines"
        );
    }
}

#[test]
fn a_log_outside_a_trace_with_a_two_line_body_parses() {
    let record = proto::LogRecord {
        time_unix_nano: 7,
        body: Some(proto::AnyValue {
            value: Some(proto::any_value::Value::StringValue(
                "line \"one\"\nline\\two".into(),
            )),
        }),
        ..Default::default()
    };
    let line = log_to_ilp(&record, &[]);
    let parsed = parse_batch(&line).expect("a log line parses");
    assert_eq!(parsed.lines().len(), 1);
    assert!(parsed.lines()[0].tags.is_empty());
    assert!(line.contains(r#"line \"one\" line\\two"#), "{line}");
}

#[test]
fn a_span_with_no_ids_parses() {
    let span = proto::Span {
        name: "a\r\nb".into(),
        ..Default::default()
    };
    let line = span_to_ilp(&span, &[]);
    assert_eq!(
        parse_batch(&line).expect("a span parses").lines().len(),
        1,
        "{line}"
    );
}

#[test]
fn a_value_that_is_not_finite_yields_no_line() {
    let mut metric = gauge("cpu");
    if let Some(proto::metric::Data::Gauge(g)) = &mut metric.data {
        g.data_points[0].value = Some(proto::number_data_point::Value::AsDouble(f64::NAN));
    }
    assert!(metric_to_ilp(&metric, &[]).is_empty());
}
