// SPDX-License-Identifier: Apache-2.0

//! `time_bucket(interval, timestamp)` evaluation and interval helpers.

use super::parse::instant_arg;
use crate::expr::EvalError;
use nodedb_types::{NdbDateTime, Value};

/// `time_bucket(interval, timestamp)` — truncate a timestamp to the start
/// of the given interval bucket.
///
/// Accepts two argument orders (both common in SQL):
/// - `time_bucket('1 hour', timestamp_col)` — interval first
/// - `time_bucket(timestamp_col, '1 hour')` — timestamp first
///
/// The interval is a string like `'1h'`, `'5m'`, `'1 hour'`, `'30 seconds'`,
/// or an integer number of seconds when paired with a typed instant.
pub(super) fn eval_time_bucket(args: &[Value]) -> Result<Value, EvalError> {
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
    Ok(Value::Integer(ts_ms.div_euclid(interval_ms) * interval_ms))
}

fn req_interval_ms(v: &Value, position: usize) -> Result<i64, EvalError> {
    let ms = match v {
        Value::String(s) => parse_interval_to_ms(s).ok_or_else(|| EvalError::ArgumentValue {
            function: "time_bucket",
            position,
            reason: format!("invalid positive interval \"{s}\""),
        })?,
        Value::Duration(d) if d.micros <= 0 => {
            return Err(EvalError::ArgumentValue {
                function: "time_bucket",
                position,
                reason: "interval must be positive".into(),
            });
        }
        // Buckets are whole milliseconds. A finer interval is refused rather
        // than rounded to another width.
        Value::Duration(d) if d.micros % 1_000 != 0 => {
            return Err(EvalError::ArgumentValue {
                function: "time_bucket",
                position,
                reason: format!("interval \"{d}\" is finer than one millisecond"),
            });
        }
        Value::Duration(d) => d.micros / 1_000,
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

    #[test]
    fn time_bucket_naive_instant_floors_to_hour() {
        let bucketed =
            eval_time_bucket(&[Value::String("1 hour".into()), naive("2020-03-05T10:00:00")]);
        assert_eq!(bucketed, Ok(naive("2020-03-05T10:00:00")));

        let bucketed =
            eval_time_bucket(&[Value::String("1 hour".into()), naive("2020-03-05T10:59:59")]);
        assert_eq!(bucketed, Ok(naive("2020-03-05T10:00:00")));
    }

    #[test]
    fn time_bucket_negative_micros_floors_toward_negative_infinity() {
        let before_epoch = Value::NaiveDateTime(NdbDateTime::from_micros(-1_800_000_000));
        let bucketed = eval_time_bucket(&[Value::String("1 hour".into()), before_epoch]);
        assert_eq!(
            bucketed,
            Ok(Value::NaiveDateTime(NdbDateTime::from_micros(
                -3_600_000_000
            )))
        );
    }

    #[test]
    fn time_bucket_integer_ms_unchanged() {
        let bucketed =
            eval_time_bucket(&[Value::String("1 hour".into()), Value::Integer(3_661_000)]);
        assert_eq!(bucketed, Ok(Value::Integer(3_600_000)));
    }

    #[test]
    fn time_bucket_integer_seconds_interval_accepts_an_instant() {
        let bucketed = eval_time_bucket(&[Value::Integer(3600), naive("2020-03-05T10:59:59")]);
        assert_eq!(bucketed, Ok(naive("2020-03-05T10:00:00")));
    }

    #[test]
    fn time_bucket_negative_integer_ms_floors_toward_negative_infinity() {
        assert_eq!(
            eval_time_bucket(&[Value::String("1 hour".into()), Value::Integer(-1_800_000)]),
            Ok(Value::Integer(-3_600_000))
        );
        assert_eq!(
            eval_time_bucket(&[Value::Integer(-1), Value::String("1 hour".into())]),
            Ok(Value::Integer(-3_600_000))
        );
        assert_eq!(
            eval_time_bucket(&[Value::String("1 hour".into()), Value::Integer(-3_600_000)]),
            Ok(Value::Integer(-3_600_000))
        );
        assert_eq!(
            eval_time_bucket(&[Value::String("1 hour".into()), Value::Integer(-3_600_001)]),
            Ok(Value::Integer(-7_200_000))
        );
    }

    #[test]
    fn a_typed_interval_buckets_by_its_exact_width() {
        let interval = |micros| Value::Duration(nodedb_types::NdbDuration::from_micros(micros));
        for (micros, bucket) in [
            (5_400_000_000, "2020-03-05T10:30:00"),
            (1_500_000, "2020-03-05T11:14:15"),
        ] {
            assert_eq!(
                eval_time_bucket(&[interval(micros), naive("2020-03-05T11:14:16")]),
                Ok(naive(bucket))
            );
        }
        for micros in [0, -1_000_000, 1_500] {
            assert!(eval_time_bucket(&[interval(micros), naive("2020-03-05T11:14:16")]).is_err());
        }
    }
}
