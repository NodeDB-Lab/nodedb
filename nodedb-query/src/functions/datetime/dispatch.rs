// SPDX-License-Identifier: Apache-2.0

//! DateTime, duration, and decimal conversion scalar dispatch.

use super::super::shared::req_text_arg;
use super::parse::{parse_instant_strict, req_duration_arg};
use super::time_bucket::eval_time_bucket;
use crate::expr::EvalError;
use crate::value_ops::to_value_number;
use nodedb_types::{InstantKind, NdbDateTime, Value};

pub(in crate::functions) fn try_eval(
    name: &str,
    args: &[Value],
) -> Option<Result<Value, EvalError>> {
    match name {
        "now" | "current_timestamp" => Some(Ok(Value::DateTime(NdbDateTime::now()))),
        "localtimestamp" => Some(Ok(Value::NaiveDateTime(NdbDateTime::now()))),
        "current_date" => {
            let c = NdbDateTime::now().components();
            Some(Ok(Value::String(format!(
                "{:04}-{:02}-{:02}",
                c.year, c.month, c.day
            ))))
        }
        "pg_date_diff" => Some(date_diff(args)),
        "current_time" | "localtime" => {
            let c = NdbDateTime::now().components();
            Some(Ok(Value::String(format!(
                "{:02}:{:02}:{:02}.{:06}",
                c.hour, c.minute, c.second, c.microsecond
            ))))
        }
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
            let days = dt.micros.div_euclid(86_400_000_000);
            (days + 4).rem_euclid(7)
        }
        "isodow" => {
            let days = dt.micros.div_euclid(86_400_000_000);
            (days + 3).rem_euclid(7) + 1
        }
        "quarter" => (c.month as i64 - 1) / 3 + 1,
        "doy" => {
            let new_year = NdbDateTime::parse(&format!("{:04}-01-01", c.year));
            let start = new_year.map_or(dt.micros, |at| at.micros);
            (dt.micros - start).div_euclid(86_400_000_000) + 1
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
        // Convert i64 directly so integers above 2^53 keep exact decimal digits.
        Some(Value::Integer(n)) => Ok(Value::String(rust_decimal::Decimal::from(*n).to_string())),
        Some(Value::Float(f)) => {
            let s = f.to_string();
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

/// The days from the second date to the first. NULL when either is NULL.
fn date_diff(args: &[Value]) -> Result<Value, EvalError> {
    let midnight = |position: usize| -> Result<Option<i64>, EvalError> {
        match args.get(position) {
            None | Some(Value::Null) => Ok(None),
            Some(value) => match crate::cast::eval_cast(value, &crate::expr::CastType::Date)? {
                Value::String(day) => Ok(NdbDateTime::parse(&day).map(|at| at.micros)),
                _ => Ok(None),
            },
        }
    };
    const MICROS_PER_DAY: i64 = 86_400_000_000;
    Ok(match (midnight(0)?, midnight(1)?) {
        (Some(end), Some(start)) => {
            Value::Integer(end.div_euclid(MICROS_PER_DAY) - start.div_euclid(MICROS_PER_DAY))
        }
        _ => Value::Null,
    })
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
    fn date_diff_accepts_typed_instants() {
        let diff = try_eval(
            "date_diff",
            &[naive("2020-03-05T10:00:00"), naive("2020-03-05T09:00:00")],
        );
        assert_eq!(diff, Some(Ok(Value::Float(3600.0))));
    }

    #[test]
    fn decimal_preserves_i64_precision_above_f64_exact_limit() {
        for n in [
            9_007_199_254_740_993i64,
            -9_007_199_254_740_993i64,
            i64::MAX,
            i64::MIN,
        ] {
            assert_eq!(
                try_eval("decimal", &[Value::Integer(n)]),
                Some(Ok(Value::String(n.to_string())))
            );
        }
        assert_eq!(
            try_eval("to_decimal", &[Value::String(" 12.50 ".into())]),
            Some(Ok(Value::String("12.50".into())))
        );
        assert!(matches!(
            try_eval("decimal", &[Value::Float(f64::NAN)]),
            Some(Err(EvalError::InvalidTextRepresentation { .. }))
        ));
        assert!(matches!(
            try_eval("decimal", &[Value::Bool(true)]),
            Some(Err(EvalError::ArgumentType { .. }))
        ));
    }

    #[test]
    fn niladic_datetime_keywords_evaluate() {
        assert!(matches!(
            try_eval("localtimestamp", &[]),
            Some(Ok(Value::NaiveDateTime(_)))
        ));
        let Some(Ok(Value::String(date))) = try_eval("current_date", &[]) else {
            panic!("expected string from current_date");
        };
        assert_eq!(date.len(), 10);
        assert_eq!(&date[4..5], "-");
        assert_eq!(&date[7..8], "-");

        for fn_name in ["current_time", "localtime"] {
            let Some(Ok(Value::String(time))) = try_eval(fn_name, &[]) else {
                panic!("expected string from {fn_name}");
            };
            assert_eq!(time.len(), 15);
            assert_eq!(&time[2..3], ":");
            assert_eq!(&time[5..6], ":");
            assert_eq!(&time[8..9], ".");
        }
    }

    #[test]
    fn extract_dow_handles_pre_epoch_dates() {
        let cases = [
            ("1970-01-01T00:00:00Z", 4),        // Thursday (epoch, days = 0)
            ("1969-12-31T12:00:00Z", 3),        // Wednesday (days = -1)
            ("1969-12-31T23:59:59.999999Z", 3), // Wednesday (micros = -1)
            ("1969-12-28T23:59:59Z", 0),        // Sunday (days = -4)
            ("1969-12-27T00:00:00Z", 6),        // Saturday (days = -5 < -4)
            ("1969-12-26T12:00:00Z", 5),        // Friday (days = -6 < -4)
            ("1969-07-20T20:17:40.500000Z", 0), // Sunday (Apollo 11)
        ];
        for (ts, expected) in cases {
            for field in ["dow", "dayofweek"] {
                assert_eq!(
                    try_eval("extract", &[Value::String(field.into()), utc(ts)]),
                    Some(Ok(Value::Integer(expected))),
                    "field={field} ts={ts}"
                );
            }
        }
    }
}
