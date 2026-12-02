// SPDX-License-Identifier: Apache-2.0

//! DateTime and duration scalar functions.
//!
//! Instant-typed arguments (`Value::DateTime`, `Value::NaiveDateTime`, or a
//! parseable ISO 8601 string) are accepted through [`instant_arg`]. A
//! function that returns an instant preserves the kind of its input:
//! `Utc` in, `DateTime` out; `Naive` in, `NaiveDateTime` out.

use super::shared::{req_num_arg, req_text_arg};
use crate::expr::EvalError;
use crate::value_ops::to_value_number;
use nodedb_types::{InstantKind, NdbDateTime, NdbDuration, Value};

/// Resolve an argument to a typed instant.
///
/// `Value::DateTime`/`Value::NaiveDateTime` pass through their own kind. A
/// `Value::String` that parses via [`NdbDateTime::parse`] resolves to
/// `InstantKind::Utc` when it ends in `Z`/`z` (the only zone marker
/// `NdbDateTime::parse` recognizes) and `InstantKind::Naive` otherwise.
/// Anything else, or a string that fails to parse, is `None`.
fn instant_arg(v: &Value) -> Option<(InstantKind, NdbDateTime)> {
    if let Some(pair) = v.as_instant() {
        return Some(pair);
    }
    let s = v.as_str()?;
    let dt = NdbDateTime::parse(s)?;
    let trimmed = s.trim();
    let kind = if trimmed.ends_with('Z') || trimmed.ends_with('z') {
        InstantKind::Utc
    } else {
        InstantKind::Naive
    };
    Some((kind, dt))
}

/// Parse a required or optional instant argument strictly.
///
/// `None` and `Value::Null` produce `Ok(None)`. Typed instants and valid ISO
/// strings succeed. Unparseable strings fail with
/// [`EvalError::InvalidDatetimeFormat`], and other types fail with
/// [`EvalError::ArgumentType`].
fn parse_instant_strict(
    v: Option<&Value>,
    function: &'static str,
    position: usize,
) -> Result<Option<(InstantKind, NdbDateTime)>, EvalError> {
    match v {
        None | Some(Value::Null) => Ok(None),
        Some(other) if other.as_instant().is_some() => Ok(other.as_instant()),
        Some(Value::String(s)) => {
            let Some(dt) = NdbDateTime::parse(s) else {
                return Err(EvalError::InvalidDatetimeFormat {
                    type_name: "timestamp",
                    text: s.clone(),
                });
            };
            let trimmed = s.trim();
            let kind = if trimmed.ends_with('Z') || trimmed.ends_with('z') {
                InstantKind::Utc
            } else {
                InstantKind::Naive
            };
            Ok(Some((kind, dt)))
        }
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position,
            expected: "a timestamp",
            got: other.type_name(),
        }),
    }
}

fn req_duration_arg(
    args: &[Value],
    idx: usize,
    function: &'static str,
) -> Result<Option<NdbDuration>, EvalError> {
    match args.get(idx) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Duration(d)) => Ok(Some(*d)),
        Some(Value::String(s)) => {
            NdbDuration::parse(s)
                .map(Some)
                .ok_or_else(|| EvalError::InvalidTextRepresentation {
                    type_name: "interval",
                    text: s.clone(),
                })
        }
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: idx + 1,
            expected: "a duration",
            got: other.type_name(),
        }),
    }
}

pub(super) fn try_eval(name: &str, args: &[Value]) -> Option<Result<Value, EvalError>> {
    match name {
        "now" | "current_timestamp" => Some(Ok(Value::DateTime(NdbDateTime::now()))),
        "datetime" => Some(eval_datetime("datetime", args)),
        "to_datetime" => Some(eval_datetime("to_datetime", args)),
        "unix_secs" => Some(
            parse_instant_strict(args.first(), "unix_secs", 1)
                .map(|opt| opt.map_or(Value::Null, |(_, dt)| Value::Integer(dt.unix_secs()))),
        ),
        "epoch_secs" => Some(
            parse_instant_strict(args.first(), "epoch_secs", 1)
                .map(|opt| opt.map_or(Value::Null, |(_, dt)| Value::Integer(dt.unix_secs()))),
        ),
        "unix_millis" => Some(
            parse_instant_strict(args.first(), "unix_millis", 1)
                .map(|opt| opt.map_or(Value::Null, |(_, dt)| Value::Integer(dt.unix_millis()))),
        ),
        "epoch_millis" => Some(
            parse_instant_strict(args.first(), "epoch_millis", 1)
                .map(|opt| opt.map_or(Value::Null, |(_, dt)| Value::Integer(dt.unix_millis()))),
        ),
        "extract" => Some(eval_extract("extract", args)),
        "date_part" => Some(eval_extract("date_part", args)),
        "date_trunc" => Some(eval_date_trunc("date_trunc", args)),
        "datetrunc" => Some(eval_date_trunc("datetrunc", args)),
        "date_add" => Some(eval_date_arith("date_add", args, true)),
        "datetime_add" => Some(eval_date_arith("datetime_add", args, true)),
        "date_sub" => Some(eval_date_arith("date_sub", args, false)),
        "datetime_sub" => Some(eval_date_arith("datetime_sub", args, false)),
        "date_diff" => Some(eval_date_diff("date_diff", args)),
        "datediff" => Some(eval_date_diff("datediff", args)),
        "duration" => Some(
            req_duration_arg(args, 0, "duration")
                .map(|opt| opt.map_or(Value::Null, |d| Value::String(d.to_human()))),
        ),
        "to_duration" => Some(
            req_duration_arg(args, 0, "to_duration")
                .map(|opt| opt.map_or(Value::Null, |d| Value::String(d.to_human()))),
        ),
        "decimal" => Some(eval_decimal("decimal", args)),
        "to_decimal" => Some(eval_decimal("to_decimal", args)),
        "time_bucket" => Some(eval_time_bucket(args)),
        _ => None,
    }
}

fn eval_datetime(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    match args.first() {
        None | Some(Value::Null) => Ok(Value::Null),
        Some(Value::Integer(micros)) => Ok(InstantKind::Utc.from_micros(*micros)),
        Some(Value::Float(f)) => Ok(InstantKind::Utc.from_micros(*f as i64)),
        Some(other) => parse_instant_strict(Some(other), function, 1)
            .map(|opt| opt.map_or(Value::Null, |(kind, dt)| kind.value(dt))),
    }
}

fn eval_extract(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(part) = req_text_arg(args, 0, function)? else {
        return Ok(Value::Null);
    };
    let Some((_, dt)) = parse_instant_strict(args.get(1), function, 2)? else {
        return Ok(Value::Null);
    };
    let c = dt.components();
    let val: i64 = match part.to_lowercase().as_str() {
        "year" | "y" => c.year as i64,
        "month" | "mon" => c.month as i64,
        "day" | "d" => c.day as i64,
        "hour" | "h" => c.hour as i64,
        "minute" | "min" | "m" => c.minute as i64,
        "second" | "sec" | "s" => c.second as i64,
        "microsecond" | "us" => c.microsecond as i64,
        "epoch" => dt.unix_secs(),
        "dow" | "dayofweek" => {
            let days = dt.micros / 86_400_000_000;
            (days + 4) % 7
        }
        _ => {
            return Err(EvalError::ArgumentValue {
                function,
                position: 1,
                reason: format!("unsupported field \"{part}\""),
            });
        }
    };
    Ok(Value::Integer(val))
}

fn eval_date_trunc(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some(part) = req_text_arg(args, 0, function)? else {
        return Ok(Value::Null);
    };
    let Some((kind, dt)) = parse_instant_strict(args.get(1), function, 2)? else {
        return Ok(Value::Null);
    };
    let c = dt.components();
    let formatted = match part.to_lowercase().as_str() {
        "year" => format!("{:04}-01-01T00:00:00Z", c.year),
        "month" => format!("{:04}-{:02}-01T00:00:00Z", c.year, c.month),
        "day" => format!("{:04}-{:02}-{:02}T00:00:00Z", c.year, c.month, c.day),
        "hour" => format!(
            "{:04}-{:02}-{:02}T{:02}:00:00Z",
            c.year, c.month, c.day, c.hour
        ),
        "minute" => format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:00Z",
            c.year, c.month, c.day, c.hour, c.minute
        ),
        "second" => format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            c.year, c.month, c.day, c.hour, c.minute, c.second
        ),
        _ => {
            return Err(EvalError::ArgumentValue {
                function,
                position: 1,
                reason: format!("unsupported truncation field \"{part}\""),
            });
        }
    };
    Ok(NdbDateTime::parse(&formatted).map_or(Value::Null, |t| kind.value(t)))
}

fn eval_date_arith(
    function: &'static str,
    args: &[Value],
    is_add: bool,
) -> Result<Value, EvalError> {
    let Some((kind, dt)) = parse_instant_strict(args.first(), function, 1)? else {
        return Ok(Value::Null);
    };
    let Some(dur) = req_duration_arg(args, 1, function)? else {
        return Ok(Value::Null);
    };
    let res = if is_add {
        dt.add_duration(dur)
    } else {
        dt.sub_duration(dur)
    };
    Ok(res.map_or(Value::Null, |r| kind.value(r)))
}

fn eval_date_diff(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    let Some((_, a)) = parse_instant_strict(args.first(), function, 1)? else {
        return Ok(Value::Null);
    };
    let Some((_, b)) = parse_instant_strict(args.get(1), function, 2)? else {
        return Ok(Value::Null);
    };
    Ok(a.duration_since(&b)
        .map(|d| to_value_number(d.as_secs_f64()))
        .unwrap_or(Value::Null))
}

fn eval_decimal(function: &'static str, args: &[Value]) -> Result<Value, EvalError> {
    match args.first() {
        None | Some(Value::Null) => Ok(Value::Null),
        Some(Value::Decimal(d)) => Ok(Value::String(d.to_string())),
        Some(Value::Integer(_) | Value::Float(_)) => {
            let n = req_num_arg(args, 0, function)?.unwrap_or(0.0);
            let s = n.to_string();
            s.parse::<rust_decimal::Decimal>()
                .map(|d| Value::String(d.to_string()))
                .map_err(|_| EvalError::InvalidTextRepresentation {
                    type_name: "numeric",
                    text: s,
                })
        }
        Some(Value::String(s)) => s
            .trim()
            .parse::<rust_decimal::Decimal>()
            .map(|d| Value::String(d.to_string()))
            .map_err(|_| EvalError::InvalidTextRepresentation {
                type_name: "numeric",
                text: s.clone(),
            }),
        Some(other) => Err(EvalError::ArgumentType {
            function,
            position: 1,
            expected: "a number or text",
            got: other.type_name(),
        }),
    }
}

/// `time_bucket(interval, timestamp)` — truncate a timestamp to the start
/// of the given interval bucket.
///
/// Accepts two argument orders (both common in SQL):
/// - `time_bucket('1 hour', timestamp_col)` — interval first
/// - `time_bucket(timestamp_col, '1 hour')` — timestamp first
///
/// The interval is a string like `'1h'`, `'5m'`, `'1 hour'`, `'30 seconds'`,
/// or an integer number of seconds when paired with a typed instant.
fn eval_time_bucket(args: &[Value]) -> Result<Value, EvalError> {
    let (Some(a0), Some(a1)) = (args.first(), args.get(1)) else {
        return Ok(Value::Null);
    };
    if matches!(a0, Value::Null) || matches!(a1, Value::Null) {
        return Ok(Value::Null);
    }

    let instant_and_interval = instant_arg(a0)
        .map(|pair| (pair, a1, 2))
        .or_else(|| instant_arg(a1).map(|pair| (pair, a0, 1)));

    if let Some(((kind, dt), interval, interval_pos)) = instant_and_interval {
        let interval_ms = req_interval_ms(interval, interval_pos)?;
        let Some(interval_us) = interval_ms.checked_mul(1000) else {
            return Err(EvalError::ArgumentValue {
                function: "time_bucket",
                position: interval_pos,
                reason: "interval is out of range".into(),
            });
        };
        let bucket = dt.micros.div_euclid(interval_us) * interval_us;
        return Ok(kind.value(NdbDateTime::from_micros(bucket)));
    }

    let (interval_ms, ts_ms) = match (a0, a1) {
        (Value::String(_) | Value::Duration(_), ts_val) => (
            req_interval_ms(a0, 1)?,
            req_epoch_ms(ts_val, "time_bucket", 2)?,
        ),
        (ts_val, Value::String(_) | Value::Duration(_)) => (
            req_interval_ms(a1, 2)?,
            req_epoch_ms(ts_val, "time_bucket", 1)?,
        ),
        (other, _) => {
            return Err(EvalError::ArgumentType {
                function: "time_bucket",
                position: 1,
                expected: "an interval or timestamp",
                got: other.type_name(),
            });
        }
    };
    Ok(Value::Integer((ts_ms / interval_ms) * interval_ms))
}

fn req_interval_ms(v: &Value, position: usize) -> Result<i64, EvalError> {
    let ms = match v {
        Value::String(s) => parse_interval_to_ms(s).ok_or_else(|| EvalError::ArgumentValue {
            function: "time_bucket",
            position,
            reason: format!("invalid positive interval \"{s}\""),
        })?,
        Value::Duration(d) => {
            parse_interval_to_ms(&d.to_human()).ok_or_else(|| EvalError::ArgumentValue {
                function: "time_bucket",
                position,
                reason: "interval must be positive".into(),
            })?
        }
        Value::Integer(secs) => {
            if *secs <= 0 {
                return Err(EvalError::ArgumentValue {
                    function: "time_bucket",
                    position,
                    reason: "interval must be positive".into(),
                });
            }
            secs.checked_mul(1000)
                .ok_or_else(|| EvalError::ArgumentValue {
                    function: "time_bucket",
                    position,
                    reason: "interval is out of range".into(),
                })?
        }
        other => {
            return Err(EvalError::ArgumentType {
                function: "time_bucket",
                position,
                expected: "an interval",
                got: other.type_name(),
            });
        }
    };
    Ok(ms)
}

fn req_epoch_ms(v: &Value, function: &'static str, position: usize) -> Result<i64, EvalError> {
    match v {
        Value::Integer(n) => Ok(*n),
        Value::Float(f) => Ok(*f as i64),
        Value::String(s) => Err(EvalError::InvalidDatetimeFormat {
            type_name: "timestamp",
            text: s.clone(),
        }),
        other => Err(EvalError::ArgumentType {
            function,
            position,
            expected: "a timestamp",
            got: other.type_name(),
        }),
    }
}

/// Parse an interval string like "1h", "5m", "1 hour", "30 seconds" to ms.
///
/// Delegates to the canonical `nodedb_types::kv_parsing::parse_interval_to_ms`.
fn parse_interval_to_ms(s: &str) -> Option<i64> {
    nodedb_types::kv_parsing::parse_interval_to_ms(s)
        .ok()
        .map(|ms| ms as i64)
        .filter(|&ms| ms > 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn naive(s: &str) -> Value {
        Value::NaiveDateTime(NdbDateTime::parse(s).expect("valid test timestamp"))
    }

    fn utc(s: &str) -> Value {
        Value::DateTime(NdbDateTime::parse(s).expect("valid test timestamp"))
    }

    #[test]
    fn date_part_year_accepts_naive_and_utc() {
        let naive_year = try_eval(
            "date_part",
            &[Value::String("year".into()), naive("2020-03-05T10:00:00")],
        );
        assert_eq!(naive_year, Some(Ok(Value::Integer(2020))));

        let utc_year = try_eval(
            "date_part",
            &[Value::String("year".into()), utc("2020-03-05T10:00:00Z")],
        );
        assert_eq!(utc_year, Some(Ok(Value::Integer(2020))));
    }

    #[test]
    fn date_trunc_preserves_utc_kind() {
        let truncated = try_eval(
            "date_trunc",
            &[Value::String("hour".into()), utc("2020-03-05T10:42:17Z")],
        );
        assert_eq!(
            truncated,
            Some(Ok(Value::DateTime(
                NdbDateTime::parse("2020-03-05T10:00:00Z").expect("valid test timestamp")
            )))
        );
    }

    #[test]
    fn time_bucket_naive_instant_floors_to_hour() {
        let bucketed = try_eval(
            "time_bucket",
            &[Value::String("1 hour".into()), naive("2020-03-05T10:00:00")],
        );
        assert_eq!(bucketed, Some(Ok(naive("2020-03-05T10:00:00"))));

        let bucketed = try_eval(
            "time_bucket",
            &[Value::String("1 hour".into()), naive("2020-03-05T10:59:59")],
        );
        assert_eq!(bucketed, Some(Ok(naive("2020-03-05T10:00:00"))));
    }

    #[test]
    fn time_bucket_negative_micros_floors_toward_negative_infinity() {
        let before_epoch = Value::NaiveDateTime(NdbDateTime::from_micros(-1_800_000_000));
        let bucketed = try_eval(
            "time_bucket",
            &[Value::String("1 hour".into()), before_epoch],
        );
        assert_eq!(
            bucketed,
            Some(Ok(Value::NaiveDateTime(NdbDateTime::from_micros(
                -3_600_000_000
            ))))
        );
    }

    #[test]
    fn time_bucket_integer_ms_unchanged() {
        let bucketed = try_eval(
            "time_bucket",
            &[Value::String("1 hour".into()), Value::Integer(3_661_000)],
        );
        assert_eq!(bucketed, Some(Ok(Value::Integer(3_600_000))));
    }

    #[test]
    fn datetime_of_naive_instant_keeps_kind() {
        let result = try_eval("datetime", &[naive("2020-03-05T10:00:00")]);
        assert_eq!(result, Some(Ok(naive("2020-03-05T10:00:00"))));
    }

    #[test]
    fn extract_on_integer_errors() {
        let result = try_eval(
            "extract",
            &[Value::String("year".into()), Value::Integer(1_583_400_000)],
        );
        assert!(matches!(result, Some(Err(EvalError::ArgumentType { .. }))));
    }

    #[test]
    fn time_bucket_integer_seconds_interval_accepts_an_instant() {
        let bucketed = try_eval(
            "time_bucket",
            &[Value::Integer(3600), naive("2020-03-05T10:59:59")],
        );
        assert_eq!(bucketed, Some(Ok(naive("2020-03-05T10:00:00"))));
    }

    #[test]
    fn date_diff_accepts_typed_instants() {
        let diff = try_eval(
            "date_diff",
            &[naive("2020-03-05T10:00:00"), naive("2020-03-05T09:00:00")],
        );
        // Seconds as float8, whole or not.
        assert_eq!(diff, Some(Ok(Value::Float(3600.0))));
    }
}
