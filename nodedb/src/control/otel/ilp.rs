// SPDX-License-Identifier: BUSL-1.1

//! Conversion helpers mapping OTLP metrics, traces, and logs to Influx Line Protocol.

use super::proto;
use crate::engine::timeseries::ilp::escape_measurement;

/// Convert an OTLP metric to ILP lines.
///
/// A metric whose name line protocol cannot carry yields no lines. Neither
/// does a value that is not finite: the parser refuses it, and one refused
/// line fails the batch.
pub(super) fn metric_to_ilp(
    metric: &proto::Metric,
    resource_tags: &[(String, String)],
) -> Vec<String> {
    let Some(name) = escape_measurement(&metric.name) else {
        return Vec::new();
    };
    let mut lines = Vec::new();
    let base_tags = format_tags(resource_tags);

    match &metric.data {
        Some(proto::metric::Data::Gauge(g)) => {
            for dp in g.data_points.iter().filter(|dp| dp.as_f64().is_finite()) {
                let dp_tags = format_dp_tags(&dp.attributes);
                let all_tags = merge_tags(&base_tags, &dp_tags);
                let ts_ns = dp.time_unix_nano;
                lines.push(format!("{name}{all_tags} value={} {ts_ns}", dp.as_f64()));
            }
        }
        Some(proto::metric::Data::Sum(s)) => {
            for dp in s.data_points.iter().filter(|dp| dp.as_f64().is_finite()) {
                let dp_tags = format_dp_tags(&dp.attributes);
                let all_tags = merge_tags(&base_tags, &dp_tags);
                let ts_ns = dp.time_unix_nano;
                lines.push(format!("{name}{all_tags} value={} {ts_ns}", dp.as_f64()));
            }
        }
        Some(proto::metric::Data::Histogram(h)) => {
            for dp in &h.data_points {
                let dp_tags = format_dp_tags(&dp.attributes);
                let all_tags = merge_tags(&base_tags, &dp_tags);
                let ts_ns = dp.time_unix_nano;
                // Emit one line per bucket + sum + count.
                for (i, &count) in dp.bucket_counts.iter().enumerate() {
                    let le = dp.explicit_bounds.get(i).copied().unwrap_or(f64::INFINITY);
                    lines.push(format!(
                        "{name}_bucket{all_tags},le={le} value={count} {ts_ns}"
                    ));
                }
                if let Some(sum) = dp.sum.filter(|sum| sum.is_finite()) {
                    lines.push(format!("{name}_sum{all_tags} value={sum} {ts_ns}"));
                }
                lines.push(format!("{name}_count{all_tags} value={} {ts_ns}", dp.count));
            }
        }
        Some(proto::metric::Data::ExponentialHistogram(eh)) => {
            for dp in &eh.data_points {
                let dp_tags = format_dp_tags(&dp.attributes);
                let all_tags = merge_tags(&base_tags, &dp_tags);
                let ts_ns = dp.time_unix_nano;
                if let Some(sum) = dp.sum.filter(|sum| sum.is_finite()) {
                    lines.push(format!("{name}_sum{all_tags} value={sum} {ts_ns}"));
                }
                lines.push(format!("{name}_count{all_tags} value={} {ts_ns}", dp.count));
            }
        }
        Some(proto::metric::Data::Summary(s)) => {
            for dp in &s.data_points {
                let dp_tags = format_dp_tags(&dp.attributes);
                let all_tags = merge_tags(&base_tags, &dp_tags);
                let ts_ns = dp.time_unix_nano;
                if dp.sum.is_finite() {
                    lines.push(format!("{name}_sum{all_tags} value={} {ts_ns}", dp.sum));
                }
                lines.push(format!("{name}_count{all_tags} value={} {ts_ns}", dp.count));
            }
        }
        None => {}
    }

    lines
}

/// Convert an OTLP span to a single ILP line.
pub(super) fn span_to_ilp(span: &proto::Span, resource_tags: &[(String, String)]) -> String {
    let base_tags = format_tags(resource_tags);
    let span_tags = format_dp_tags(&span.attributes);
    let all_tags = merge_tags(&base_tags, &span_tags);
    let trace_id = optional_tag("trace_id", &hex::encode(&span.trace_id));
    let span_id = optional_tag("span_id", &hex::encode(&span.span_id));
    let duration_ns = span
        .end_time_unix_nano
        .saturating_sub(span.start_time_unix_nano);

    format!(
        "otel_traces{all_tags}{trace_id}{span_id} \
         name=\"{}\",duration_ns={duration_ns}i,kind={}i {}",
        escape_ilp_string(&span.name),
        span.kind,
        span.start_time_unix_nano
    )
}

/// Convert an OTLP log record to a single ILP line.
pub(super) fn log_to_ilp(record: &proto::LogRecord, resource_tags: &[(String, String)]) -> String {
    let base_tags = format_tags(resource_tags);
    let log_tags = format_dp_tags(&record.attributes);
    let all_tags = merge_tags(&base_tags, &log_tags);
    let trace_id = optional_tag("trace_id", &hex::encode(&record.trace_id));
    let body = record
        .body
        .as_ref()
        .and_then(|v| match &v.value {
            Some(proto::any_value::Value::StringValue(s)) => Some(s.as_str()),
            _ => None,
        })
        .unwrap_or("");

    let severity = optional_tag("severity", &record.severity_text);
    format!(
        "otel_logs{all_tags}{trace_id}{severity} \
         body=\"{}\",severity_number={}i {}",
        escape_ilp_string(body),
        record.severity_number,
        record.time_unix_nano
    )
}

/// `,key=value`, or nothing for an empty value, which the parser refuses.
fn optional_tag(key: &str, value: &str) -> String {
    if value.is_empty() {
        String::new()
    } else {
        format!(",{key}={}", escape_ilp_tag(value))
    }
}

fn format_tags(tags: &[(String, String)]) -> String {
    if tags.is_empty() {
        return String::new();
    }
    let pairs: Vec<String> = tags
        .iter()
        .filter(|(k, v)| !k.is_empty() && !v.is_empty())
        .map(|(k, v)| format!("{}={}", escape_ilp_tag(k), escape_ilp_tag(v)))
        .collect();
    if pairs.is_empty() {
        String::new()
    } else {
        format!(",{}", pairs.join(","))
    }
}

fn format_dp_tags(attrs: &[proto::KeyValue]) -> String {
    let pairs: Vec<String> = attrs
        .iter()
        .map(|kv| (kv.key.as_str(), kv.string_value()))
        // An empty key or value is no tag, and the line would not parse.
        .filter(|(key, value)| !key.is_empty() && !value.is_empty())
        .map(|(key, value)| format!("{}={}", escape_ilp_tag(key), escape_ilp_tag(value)))
        .collect();
    if pairs.is_empty() {
        String::new()
    } else {
        format!(",{}", pairs.join(","))
    }
}

fn merge_tags(a: &str, b: &str) -> String {
    format!("{a}{b}")
}

/// Escape a tag key or value. A newline ends a line, so it becomes a space.
fn escape_ilp_tag(s: &str) -> String {
    s.replace(['\n', '\r'], " ")
        .replace('\\', "\\\\")
        .replace(',', "\\,")
        .replace('=', "\\=")
        .replace(' ', "\\ ")
}

/// Escape a string field. The parser has no escape for a line break and splits
/// the batch at one, so it becomes a space.
fn escape_ilp_string(s: &str) -> String {
    s.replace(['\n', '\r'], " ")
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
}

#[cfg(test)]
#[path = "ilp_tests.rs"]
mod tests;
