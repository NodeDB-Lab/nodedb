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
#[path = "query_tests.rs"]
mod tests;
