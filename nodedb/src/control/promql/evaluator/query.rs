//! Top-level entry points: instant and range query evaluation.

use std::collections::BTreeMap;

use super::super::ast::Expr;
use super::super::error::PromqlError;
use super::super::types::*;
use super::context::EvalContext;
use super::dispatch::eval;
use super::helpers::labels_key;

/// Evaluate a PromQL expression at a single timestamp (instant query).
pub fn evaluate_instant(ctx: &EvalContext, expr: &Expr) -> Result<Value, PromqlError> {
    eval(ctx, expr)
}

/// Check that `[start_ms, end_ms]` with `step_ms` is ordered, has a positive
/// step, and produces at most `max_points_per_series` evaluation points.
pub fn check_range_points(
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
    max_points_per_series: usize,
) -> Result<usize, PromqlError> {
    if step_ms <= 0 {
        return Err(PromqlError::BadParameter {
            param: "step".to_owned(),
            detail: "step must be a positive duration".to_owned(),
        });
    }
    if end_ms < start_ms {
        return Err(PromqlError::BadParameter {
            param: "end".to_owned(),
            detail: "end timestamp must not be before start time".to_owned(),
        });
    }
    let points = end_ms.abs_diff(start_ms) as u128 / (step_ms as u128) + 1;
    usize::try_from(points)
        .ok()
        .filter(|&p| p <= max_points_per_series)
        .ok_or(PromqlError::TooManyPoints {
            limit: max_points_per_series,
        })
}

/// Evaluate a PromQL expression over a time range with steps (range query).
pub fn evaluate_range(
    ctx: &EvalContext,
    expr: &Expr,
    start_ms: i64,
    end_ms: i64,
    step_ms: i64,
) -> Result<Value, PromqlError> {
    check_range_points(start_ms, end_ms, step_ms, ctx.max_points_per_series)?;
    let mut result_series: BTreeMap<String, RangeSeries> = BTreeMap::new();

    let mut ts = start_ms;
    while ts <= end_ms {
        let step_ctx = EvalContext {
            series: std::sync::Arc::clone(&ctx.series),
            timestamp_ms: ts,
            lookback_ms: ctx.lookback_ms,
            max_points_per_series: ctx.max_points_per_series,
        };
        let val = eval(&step_ctx, expr)?;

        if let Value::Vector(samples) = val {
            for s in samples {
                let key = labels_key(&s.labels);
                let entry = result_series.entry(key).or_insert_with(|| RangeSeries {
                    labels: s.labels,
                    samples: vec![],
                });
                entry.samples.push(Sample {
                    timestamp_ms: ts,
                    value: s.value,
                });
            }
        } else if let Value::Scalar(v, _) = val {
            let key = "__scalar__".to_string();
            let entry = result_series.entry(key).or_insert_with(|| RangeSeries {
                labels: Labels::new(),
                samples: vec![],
            });
            entry.samples.push(Sample {
                timestamp_ms: ts,
                value: v,
            });
        }

        match ts.checked_add(step_ms) {
            Some(next) => ts = next,
            None => break,
        }
    }

    Ok(Value::Matrix(result_series.into_values().collect()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::promql::lexer::tokenize;
    use crate::control::promql::parser;

    fn eval_query(query: &str, series: Vec<Series>, ts: i64) -> Value {
        let tokens = tokenize(query).unwrap();
        let expr = parser::parse(&tokens).unwrap();
        let ctx = EvalContext {
            series: series.into(),
            timestamp_ms: ts,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            max_points_per_series: DEFAULT_MAX_POINTS_PER_SERIES,
        };
        evaluate_instant(&ctx, &expr).unwrap()
    }

    fn make_series(name: &str, labels: &[(&str, &str)], samples: &[(i64, f64)]) -> Series {
        let mut l = Labels::new();
        l.insert("__name__".into(), name.into());
        for (k, v) in labels {
            l.insert(k.to_string(), v.to_string());
        }
        Series {
            labels: l,
            samples: samples
                .iter()
                .map(|&(t, v)| Sample {
                    timestamp_ms: t,
                    value: v,
                })
                .collect(),
        }
    }

    #[test]
    fn scalar_eval() {
        let val = eval_query("42", vec![], 1000);
        assert!(matches!(val, Value::Scalar(v, _) if (v - 42.0).abs() < f64::EPSILON));
    }

    #[test]
    fn vector_selector() {
        let series = vec![make_series(
            "up",
            &[("job", "api")],
            &[(900, 1.0), (1000, 1.0)],
        )];
        let val = eval_query("up", series, 1000);
        if let Value::Vector(v) = val {
            assert_eq!(v.len(), 1);
            assert!((v[0].value - 1.0).abs() < f64::EPSILON);
        } else {
            panic!("expected vector");
        }
    }

    #[test]
    fn rate_function_eval() {
        let series = vec![make_series(
            "requests",
            &[("job", "api")],
            &[(0, 0.0), (1000, 10.0), (2000, 20.0), (3000, 30.0)],
        )];
        let val = eval_query("rate(requests[5m])", series, 3000);
        if let Value::Vector(v) = val {
            assert_eq!(v.len(), 1);
            assert!((v[0].value - 10.0).abs() < 1e-9);
        } else {
            panic!("expected vector");
        }
    }

    #[test]
    fn binary_scalar_op() {
        let series = vec![make_series("cpu", &[], &[(1000, 0.8)])];
        let val = eval_query("cpu * 100", series, 1000);
        if let Value::Vector(v) = val {
            assert_eq!(v.len(), 1);
            assert!((v[0].value - 80.0).abs() < 1e-9);
        } else {
            panic!("expected vector");
        }
    }

    #[test]
    fn sum_aggregation() {
        let series = vec![
            make_series("requests", &[("job", "api")], &[(1000, 10.0)]),
            make_series("requests", &[("job", "web")], &[(1000, 20.0)]),
        ];
        let val = eval_query("sum(requests)", series, 1000);
        if let Value::Vector(v) = val {
            assert_eq!(v.len(), 1);
            assert!((v[0].value - 30.0).abs() < 1e-9);
        } else {
            panic!("expected vector");
        }
    }

    #[test]
    fn sum_by_aggregation() {
        let series = vec![
            make_series(
                "requests",
                &[("job", "api"), ("env", "prod")],
                &[(1000, 10.0)],
            ),
            make_series(
                "requests",
                &[("job", "web"), ("env", "prod")],
                &[(1000, 20.0)],
            ),
            make_series(
                "requests",
                &[("job", "api"), ("env", "dev")],
                &[(1000, 5.0)],
            ),
        ];
        let val = eval_query("sum by (env) (requests)", series, 1000);
        if let Value::Vector(v) = val {
            assert_eq!(v.len(), 2);
            let prod = v
                .iter()
                .find(|s| s.labels.get("env") == Some(&"prod".into()));
            assert!((prod.unwrap().value - 30.0).abs() < 1e-9);
        } else {
            panic!("expected vector");
        }
    }

    #[test]
    fn range_query() {
        let series = vec![make_series(
            "up",
            &[("job", "api")],
            &[(1000, 1.0), (2000, 1.0), (3000, 0.0)],
        )];
        let tokens = tokenize("up").unwrap();
        let expr = parser::parse(&tokens).unwrap();
        let ctx = EvalContext {
            series: series.into(),
            timestamp_ms: 0,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            max_points_per_series: DEFAULT_MAX_POINTS_PER_SERIES,
        };
        let val = evaluate_range(&ctx, &expr, 1000, 3000, 1000).unwrap();
        if let Value::Matrix(m) = val {
            assert_eq!(m.len(), 1);
            assert_eq!(m[0].samples.len(), 3);
        } else {
            panic!("expected matrix");
        }
    }

    /// `up` at 1..=10 every second, value equal to the second.
    fn counting_series() -> Vec<Series> {
        let samples: Vec<(i64, f64)> = (1..=10).map(|s| (s * 1000, s as f64)).collect();
        vec![make_series("up", &[("job", "api")], &samples)]
    }

    fn scalar_of(val: Value) -> f64 {
        match val {
            Value::Vector(v) if v.len() == 1 => v[0].value,
            other => panic!("expected one-element vector, got {other:?}"),
        }
    }

    #[test]
    fn subquery_steps_are_aligned_and_left_open() {
        // Steps at 6s..=10s: the window (5s, 10s] excludes 5s.
        let max = scalar_of(eval_query(
            "max_over_time(up[5s:1s])",
            counting_series(),
            10_000,
        ));
        let min = scalar_of(eval_query(
            "min_over_time(up[5s:1s])",
            counting_series(),
            10_000,
        ));
        assert_eq!((min, max), (6.0, 10.0));
        let count = scalar_of(eval_query(
            "count_over_time(up[5s:1s])",
            counting_series(),
            10_000,
        ));
        assert_eq!(count, 5.0);
    }

    #[test]
    fn subquery_offset_shifts_the_window() {
        let max = scalar_of(eval_query(
            "max_over_time(up[5s:1s] offset 2s)",
            counting_series(),
            10_000,
        ));
        assert_eq!(max, 8.0);
    }

    #[test]
    fn subquery_default_step_is_one_minute() {
        // No multiple of 60s falls inside (5s, 10s].
        let val = eval_query("max_over_time(up[5s:])", counting_series(), 10_000);
        assert!(
            matches!(val, Value::Vector(ref v) if v.is_empty()),
            "{val:?}"
        );
    }

    #[test]
    fn quantile_over_time_takes_its_scalar_first() {
        let val = eval_query("quantile_over_time(1, up[20s])", counting_series(), 10_000);
        assert_eq!(scalar_of(val), 10.0);
    }

    #[test]
    fn subquery_over_a_function_result() {
        // rate over [2s] is 1/s at every step.
        let val = eval_query(
            "avg_over_time(rate(up[2s])[4s:1s])",
            counting_series(),
            10_000,
        );
        assert!((scalar_of(val) - 1.0).abs() < 1e-9);
    }

    #[test]
    fn evaluate_range_enforces_order_point_cap_and_checked_step() {
        let tokens = tokenize("up").unwrap();
        let expr = parser::parse(&tokens).unwrap();
        let series = vec![make_series("up", &[], &[(1000, 1.0)])];
        let ctx = EvalContext {
            series: series.into(),
            timestamp_ms: 0,
            lookback_ms: DEFAULT_LOOKBACK_MS,
            max_points_per_series: 3,
        };

        assert!(matches!(
            evaluate_range(&ctx, &expr, 3000, 1000, 1000),
            Err(PromqlError::BadParameter { .. })
        ));
        assert!(matches!(
            evaluate_range(&ctx, &expr, 1000, 3000, 0),
            Err(PromqlError::BadParameter { .. })
        ));
        assert!(matches!(
            evaluate_range(&ctx, &expr, 1000, 4000, 1000),
            Err(PromqlError::TooManyPoints { limit: 3 })
        ));
        assert!(matches!(
            evaluate_range(&ctx, &expr, i64::MIN, i64::MAX, 1),
            Err(PromqlError::TooManyPoints { limit: 3 })
        ));

        // Exact cap passes, and upper bound near i64::MAX stops cleanly without wrapping.
        assert!(evaluate_range(&ctx, &expr, 1000, 3000, 1000).is_ok());
        assert!(evaluate_range(&ctx, &expr, i64::MAX - 500, i64::MAX, 1000).is_ok());
        assert!(evaluate_range(&ctx, &expr, i64::MAX, i64::MAX, 1000).is_ok());
    }
}
