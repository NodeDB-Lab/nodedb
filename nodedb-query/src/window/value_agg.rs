// SPDX-License-Identifier: Apache-2.0

//! Aggregate window functions (sum, count, avg, min, max, first_value, last_value, nth_value)
//! and frame-bound resolution for the Value-native evaluator.

use std::collections::HashMap;

use nodedb_crs::CrsContext;
use nodedb_types::Value;

use super::arg::parse_nth_position;
use super::extremum::{extremum_direction, value_replaces};
use super::spec::{FrameBound, WindowFrame, WindowFuncSpec};
use super::value_eval::{WindowError, cmp_values, eval_arg_for_row, order_keys_equal_v, set_cell};
use crate::numeric_sum::ExactSum;

pub(super) fn apply_v_aggregate(
    rows: &mut [Vec<Value>],
    indices: &[usize],
    column_index: &HashMap<String, usize>,
    crs: &CrsContext<'_>,
    spec: &WindowFuncSpec,
    write_col: usize,
) -> Result<(), WindowError> {
    let use_running = spec.frame.mode == "range"
        && matches!(spec.frame.start, FrameBound::UnboundedPreceding)
        && matches!(spec.frame.end, FrameBound::CurrentRow);

    if use_running {
        apply_v_running_aggregate(rows, indices, column_index, crs, spec, write_col)
    } else {
        apply_v_per_row_aggregate(rows, indices, column_index, crs, spec, write_col)
    }
}

fn eval_arg(
    spec: &WindowFuncSpec,
    row: &[Value],
    column_index: &HashMap<String, usize>,
    crs: &CrsContext<'_>,
) -> Result<Value, WindowError> {
    match spec.args.first() {
        Some(expr) => Ok(eval_arg_for_row(expr, row, column_index, crs)?),
        None => Ok(Value::Null),
    }
}

fn apply_v_running_aggregate(
    rows: &mut [Vec<Value>],
    indices: &[usize],
    column_index: &HashMap<String, usize>,
    crs: &CrsContext<'_>,
    spec: &WindowFuncSpec,
    write_col: usize,
) -> Result<(), WindowError> {
    let len = indices.len();
    if len == 0 {
        return Ok(());
    }

    let nth = if spec.func_name == "nth_value" {
        parse_nth_position(spec)?
    } else {
        None
    };

    // SUM / AVG total exactly per `ExactSum`.
    let mut running_sum = ExactSum::new();
    let mut running_count = 0u64;
    // MIN / MAX hold the original argument value, compared exactly.
    let extremum_dir = extremum_direction(&spec.func_name);
    let mut running_extreme: Option<Value> = None;
    let mut peer_start = 0usize;

    for pos in 0..len {
        let i = indices[pos];
        let val = match rows.get(i) {
            Some(row) => eval_arg(spec, row, column_index, crs)?,
            None => Value::Null,
        };

        if let Some(want_max) = extremum_dir
            && !val.is_null()
            && value_replaces(&val, running_extreme.as_ref(), want_max)
        {
            running_extreme = Some(val.clone());
        }
        if matches!(spec.func_name.as_str(), "sum" | "avg") && is_window_number(&val) {
            running_sum.add_value(&val);
            running_count += 1;
        } else if spec.func_name == "count" && (spec.args.is_empty() || !val.is_null()) {
            // `COUNT(*)` counts every row; `COUNT(expr)` counts rows whose
            // argument is non-NULL, including non-numeric values.
            running_count += 1;
        }

        let is_last_in_group = pos + 1 == len
            || !order_keys_equal_v(rows, i, indices[pos + 1], column_index, crs, &spec.order_by)?;

        if is_last_in_group {
            let result = match spec.func_name.as_str() {
                "sum" => running_sum.sum()?,
                "count" => Value::Integer(running_count as i64),
                "avg" => running_sum.avg_value()?,
                "min" | "max" => running_extreme.clone().unwrap_or(Value::Null),
                "first_value" => match rows.get(indices[0]) {
                    Some(row) => eval_arg(spec, row, column_index, crs)?,
                    None => Value::Null,
                },
                "last_value" => match rows.get(indices[pos]) {
                    Some(row) => eval_arg(spec, row, column_index, crs)?,
                    None => Value::Null,
                },
                "nth_value" => match nth {
                    Some(n) if pos + 1 >= n => match rows.get(indices[n - 1]) {
                        Some(row) => eval_arg(spec, row, column_index, crs)?,
                        None => Value::Null,
                    },
                    _ => Value::Null,
                },
                _ => Value::Null,
            };

            for &peer_idx in &indices[peer_start..=pos] {
                set_cell(rows, peer_idx, write_col, result.clone());
            }
            peer_start = pos + 1;
        }
    }
    Ok(())
}

fn apply_v_per_row_aggregate(
    rows: &mut [Vec<Value>],
    indices: &[usize],
    column_index: &HashMap<String, usize>,
    crs: &CrsContext<'_>,
    spec: &WindowFuncSpec,
    write_col: usize,
) -> Result<(), WindowError> {
    let len = indices.len();
    if len == 0 {
        return Ok(());
    }

    let order_expr = spec.order_by.first().map(|key| &key.expr);
    let order_values: Vec<Value> = indices
        .iter()
        .map(|&i| match (order_expr, rows.get(i)) {
            (Some(expr), Some(row)) => Ok(eval_arg_for_row(expr, row, column_index, crs)?),
            _ => Ok(Value::Null),
        })
        .collect::<Result<Vec<_>, WindowError>>()?;

    let peer_groups: Vec<usize> = if spec.frame.mode == "groups" {
        build_v_peer_groups(&order_values)
    } else {
        Vec::new()
    };

    let arg_vals: Vec<Value> = indices
        .iter()
        .map(|&i| match rows.get(i) {
            Some(row) => eval_arg(spec, row, column_index, crs),
            None => Ok(Value::Null),
        })
        .collect::<Result<Vec<_>, WindowError>>()?;
    let ascending = spec.order_by.first().is_none_or(|k| k.ascending);
    let nth = if spec.func_name == "nth_value" {
        parse_nth_position(spec)?
    } else {
        None
    };
    let results: Vec<Value> = (0..len)
        .map(|pos| {
            let bounds = evaluate_v_frame_bounds(
                &spec.frame,
                pos,
                len,
                &order_values,
                &peer_groups,
                ascending,
            );
            aggregate_v_slice(&arg_vals, spec, bounds, nth)
        })
        .collect::<Result<_, _>>()?;

    for (pos, result) in results.into_iter().enumerate() {
        set_cell(rows, indices[pos], write_col, result);
    }
    Ok(())
}

/// A window SUM / AVG / MIN / MAX input: an integer, float, or decimal.
fn is_window_number(v: &Value) -> bool {
    matches!(v, Value::Integer(_) | Value::Float(_) | Value::Decimal(_))
}

/// Aggregate the evaluated argument over the resolved frame slice
/// `[start_idx, end_idx]` (partition positions). `None` represents an empty frame.
fn aggregate_v_slice(
    arg_vals: &[Value],
    spec: &WindowFuncSpec,
    bounds: Option<(usize, usize)>,
    nth: Option<usize>,
) -> Result<Value, WindowError> {
    let empty_value = || {
        if spec.func_name == "count" {
            Value::Integer(0)
        } else {
            Value::Null
        }
    };
    let Some((start_idx, end_idx)) = bounds else {
        return Ok(empty_value());
    };
    let Some(frame_values) = arg_vals.get(start_idx..=end_idx) else {
        return Ok(empty_value());
    };
    let slice_count = frame_values.len();
    let frame_sum = || {
        let mut acc = ExactSum::new();
        for v in frame_values {
            acc.add_value(v);
        }
        acc
    };

    Ok(match spec.func_name.as_str() {
        "sum" => frame_sum().sum()?,
        // `COUNT(*)` counts frame rows; `COUNT(expr)` counts the rows whose
        // argument is non-NULL.
        "count" => {
            let counted = if spec.args.is_empty() {
                slice_count
            } else {
                frame_values.iter().filter(|v| !v.is_null()).count()
            };
            Value::Integer(counted as i64)
        }
        "avg" => frame_sum().avg_value()?,
        "min" | "max" => {
            let want_max = spec.func_name == "max";
            let mut best: Option<&Value> = None;
            for candidate in frame_values.iter().filter(|v| !v.is_null()) {
                if value_replaces(candidate, best, want_max) {
                    best = Some(candidate);
                }
            }
            best.cloned().unwrap_or(Value::Null)
        }
        "first_value" => frame_values.first().cloned().unwrap_or(Value::Null),
        "last_value" => frame_values.last().cloned().unwrap_or(Value::Null),
        "nth_value" => nth
            .and_then(|n| frame_values.get(n - 1).cloned())
            .unwrap_or(Value::Null),
        _ => Value::Null,
    })
}

fn build_v_peer_groups(order_values: &[Value]) -> Vec<usize> {
    let mut groups = Vec::with_capacity(order_values.len());
    let mut current_group = 0usize;
    for (i, val) in order_values.iter().enumerate() {
        if i > 0
            && !matches!(
                cmp_values(val, &order_values[i - 1]),
                std::cmp::Ordering::Equal
            )
        {
            current_group += 1;
        }
        groups.push(current_group);
    }
    groups
}

pub(super) fn evaluate_v_frame_bounds(
    frame: &WindowFrame,
    pos: usize,
    len: usize,
    order_values: &[Value],
    peer_groups: &[usize],
    ascending: bool,
) -> Option<(usize, usize)> {
    if len == 0 || pos >= len {
        return None;
    }
    match frame.mode.as_str() {
        "rows" => super::frame::rows_bounds(&frame.start, &frame.end, pos, len),
        "range" => {
            super::frame::range_bounds(&frame.start, &frame.end, pos, len, order_values, ascending)
        }
        "groups" => super::frame::groups_bounds(&frame.start, &frame.end, pos, len, peer_groups),
        _ => Some((0, len - 1)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::expr::types::SqlExpr;

    fn col(name: &str) -> SqlExpr {
        SqlExpr::Column(name.to_string())
    }

    fn ci(names: &[&str]) -> HashMap<String, usize> {
        names
            .iter()
            .enumerate()
            .map(|(i, n)| (n.to_string(), i))
            .collect()
    }

    fn rows_v(vals: &[i64]) -> Vec<Vec<Value>> {
        vals.iter().map(|&v| vec![Value::Integer(v)]).collect()
    }

    fn agg_spec(func: &str, frame: WindowFrame, order_by: Vec<(SqlExpr, bool)>) -> WindowFuncSpec {
        WindowFuncSpec {
            alias: format!("w_{func}"),
            func_name: func.to_string(),
            args: vec![col("v")],
            partition_by: vec![],
            order_by: order_by
                .into_iter()
                .map(|(expr, ascending)| crate::window::WindowOrderKey::new(expr, ascending))
                .collect(),
            frame,
        }
    }

    /// Drive `apply_v_aggregate` over the whole single-partition row set the
    /// same way `evaluate_window_functions_value` does (push a Null cell, then
    /// fill it), returning the produced column.
    fn run_agg(rows: &mut [Vec<Value>], cols: &HashMap<String, usize>, spec: &WindowFuncSpec) {
        let write_col = rows.first().map(|r| r.len()).unwrap_or(0);
        for row in rows.iter_mut() {
            row.push(Value::Null);
        }
        let indices: Vec<usize> = (0..rows.len()).collect();
        apply_v_aggregate(
            rows,
            &indices,
            cols,
            &nodedb_crs::CrsContext::builtin_only(),
            spec,
            write_col,
        )
        .unwrap();
    }

    fn frame(mode: &str, start: FrameBound, end: FrameBound) -> WindowFrame {
        WindowFrame {
            mode: mode.into(),
            start,
            end,
        }
    }

    #[test]
    fn running_sum_is_cumulative() {
        // Default frame (range, unbounded preceding → current row) with a
        // strictly increasing order key → cumulative sum.
        let cols = ci(&["v"]);
        let mut rows = rows_v(&[1, 2, 3]);
        let s = agg_spec("sum", WindowFrame::default(), vec![(col("v"), true)]);
        run_agg(&mut rows, &cols, &s);
        let got: Vec<f64> = rows.iter().map(|r| r[1].as_f64().unwrap()).collect();
        assert_eq!(got, vec![1.0, 3.0, 6.0]);
    }

    #[test]
    fn running_sum_shares_value_across_peers() {
        // Tied order keys form a peer group; the running aggregate assigns the
        // group's running total to every peer.
        let cols = ci(&["v"]);
        let mut rows = rows_v(&[5, 5, 9]);
        let s = agg_spec("sum", WindowFrame::default(), vec![(col("v"), true)]);
        run_agg(&mut rows, &cols, &s);
        let got: Vec<f64> = rows.iter().map(|r| r[1].as_f64().unwrap()).collect();
        assert_eq!(got, vec![10.0, 10.0, 19.0]);
    }

    #[test]
    fn rows_frame_sliding_sum() {
        let cols = ci(&["v"]);
        let mut rows = rows_v(&[10, 20, 30]);
        let s = agg_spec(
            "sum",
            frame("rows", FrameBound::Preceding(1), FrameBound::CurrentRow),
            vec![(col("v"), true)],
        );
        run_agg(&mut rows, &cols, &s);
        let got: Vec<f64> = rows.iter().map(|r| r[1].as_f64().unwrap()).collect();
        assert_eq!(got, vec![10.0, 30.0, 50.0]);
    }

    #[test]
    fn rows_frame_count_and_avg() {
        let cols = ci(&["v"]);
        let f = frame(
            "rows",
            FrameBound::UnboundedPreceding,
            FrameBound::CurrentRow,
        );

        let mut rows = rows_v(&[4, 8, 12]);
        let cnt = agg_spec("count", f.clone(), vec![(col("v"), true)]);
        run_agg(&mut rows, &cols, &cnt);
        let counts: Vec<i64> = rows
            .iter()
            .map(|r| match r[1] {
                Value::Integer(n) => n,
                _ => panic!("count must be integer"),
            })
            .collect();
        assert_eq!(counts, vec![1, 2, 3]);

        let mut rows = rows_v(&[4, 8, 12]);
        let avg = agg_spec("avg", f, vec![(col("v"), true)]);
        run_agg(&mut rows, &cols, &avg);
        // PostgreSQL: a running avg over integers is numeric at the division
        // scale, 16 fractional digits here.
        let avgs: Vec<String> = rows
            .iter()
            .map(|r| match &r[1] {
                Value::Decimal(d) => d.to_string(),
                other => panic!("avg over integers is numeric, got {other:?}"),
            })
            .collect();
        assert_eq!(
            avgs,
            vec![
                "4.0000000000000000",
                "6.0000000000000000",
                "8.0000000000000000"
            ]
        );
    }

    #[test]
    fn rows_frame_min_max() {
        let cols = ci(&["v"]);
        let f = frame(
            "rows",
            FrameBound::UnboundedPreceding,
            FrameBound::UnboundedFollowing,
        );

        let mut rows = rows_v(&[3, 1, 2]);
        let mn = agg_spec("min", f.clone(), vec![]);
        run_agg(&mut rows, &cols, &mn);
        assert!((rows[0][1].as_f64().unwrap() - 1.0).abs() < 1e-9);

        let mut rows = rows_v(&[3, 1, 2]);
        let mx = agg_spec("max", f, vec![]);
        run_agg(&mut rows, &cols, &mx);
        assert!((rows[0][1].as_f64().unwrap() - 3.0).abs() < 1e-9);
    }

    fn whole_partition() -> WindowFrame {
        frame(
            "rows",
            FrameBound::UnboundedPreceding,
            FrameBound::UnboundedFollowing,
        )
    }

    #[test]
    fn frame_min_max_keep_integers_above_2_pow_53_exact() {
        let cols = ci(&["v"]);
        let vals = [9_007_199_254_740_993, 9_007_199_254_740_992];

        let mut rows = rows_v(&vals);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Integer(9_007_199_254_740_992));

        let mut rows = rows_v(&vals);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Integer(9_007_199_254_740_993));
    }

    #[test]
    fn sum_keeps_integers_above_2_pow_53_exact() {
        let cols = ci(&["v"]);
        let vals = [9_007_199_254_740_993, 9_007_199_254_740_992];

        let mut rows = rows_v(&vals);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("sum", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Integer(18_014_398_509_481_985));

        let mut rows = rows_v(&[9_007_199_254_740_993, 1]);
        let running = agg_spec("sum", WindowFrame::default(), vec![(col("v"), false)]);
        run_agg(&mut rows, &cols, &running);
        assert_eq!(rows[0][1], Value::Integer(9_007_199_254_740_993));
        assert_eq!(rows[1][1], Value::Integer(9_007_199_254_740_994));

        let mut rows = rows_v(&vals);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("avg", whole_partition(), vec![]),
        );
        // PostgreSQL: avg over these bigints is 9007199254740992.5000.
        assert_eq!(
            rows[0][1],
            Value::Decimal(rust_decimal::Decimal::from_str_exact("9007199254740992.5000").unwrap())
        );
    }

    #[test]
    fn sum_past_i64_is_decimal_and_u64_counts() {
        let cols = ci(&["v"]);
        let mut rows = vec![
            vec![Value::Integer(i64::MAX)],
            vec![Value::from_u64(u64::MAX)],
        ];
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("sum", whole_partition(), vec![]),
        );
        assert_eq!(
            rows[0][1],
            Value::Decimal(rust_decimal::Decimal::from_i128_with_scale(
                i128::from(i64::MAX) + i128::from(u64::MAX),
                0
            ))
        );

        let mut rows = vec![
            vec![Value::Integer(i64::MAX)],
            vec![Value::from_u64(u64::MAX)],
        ];
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::from_u64(u64::MAX));
    }

    #[test]
    fn sum_mixed_int_float_is_float_and_nan_is_the_largest_extreme() {
        let cols = ci(&["v"]);
        let mixed = || vec![vec![Value::Integer(2)], vec![Value::Float(0.5)]];
        let mut rows = mixed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("sum", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Float(2.5));

        let with_nan = || {
            vec![
                vec![Value::Float(f64::NAN)],
                vec![Value::Integer(4)],
                vec![Value::Integer(9)],
            ]
        };
        let mut rows = with_nan();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Integer(4));
        // NaN sorts above every number, as in PostgreSQL.
        let mut rows = with_nan();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", whole_partition(), vec![]),
        );
        assert!(matches!(rows[0][1], Value::Float(f) if f.is_nan()));
    }

    #[test]
    fn frame_min_max_over_nanosecond_timestamps() {
        let cols = ci(&["v"]);
        let ts = [
            1_700_000_000_000_000_001,
            1_700_000_000_000_000_003,
            1_700_000_000_000_000_002,
        ];

        let mut rows = rows_v(&ts);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", whole_partition(), vec![]),
        );
        assert_eq!(rows[1][1], Value::Integer(1_700_000_000_000_000_001));

        let mut rows = rows_v(&ts);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", whole_partition(), vec![]),
        );
        assert_eq!(rows[1][1], Value::Integer(1_700_000_000_000_000_003));
    }

    #[test]
    fn frame_min_max_mixed_int_float_return_original_type() {
        let cols = ci(&["v"]);
        let mixed = || {
            vec![
                vec![Value::Integer(9_007_199_254_740_993)],
                vec![Value::Float(9_007_199_254_740_992.0)],
                vec![Value::Float(1.5)],
                vec![Value::Integer(2)],
            ]
        };

        let mut rows = mixed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Float(1.5));

        let mut rows = mixed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Integer(9_007_199_254_740_993));
    }

    #[test]
    fn running_min_max_keep_integers_exact() {
        // Default frame, distinct order keys `k`: running extreme per row.
        let cols = ci(&["v", "k"]);
        let keyed = || {
            vec![
                vec![Value::Integer(9_007_199_254_740_993), Value::Integer(1)],
                vec![Value::Integer(9_007_199_254_740_992), Value::Integer(2)],
                vec![Value::Integer(9_007_199_254_740_995), Value::Integer(3)],
            ]
        };
        let order = vec![(col("k"), true)];

        let mut rows = keyed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", WindowFrame::default(), order.clone()),
        );
        let mins: Vec<Value> = rows.iter().map(|r| r[2].clone()).collect();
        assert_eq!(
            mins,
            vec![
                Value::Integer(9_007_199_254_740_993),
                Value::Integer(9_007_199_254_740_992),
                Value::Integer(9_007_199_254_740_992),
            ]
        );

        let mut rows = keyed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", WindowFrame::default(), order),
        );
        let maxes: Vec<Value> = rows.iter().map(|r| r[2].clone()).collect();
        assert_eq!(
            maxes,
            vec![
                Value::Integer(9_007_199_254_740_993),
                Value::Integer(9_007_199_254_740_993),
                Value::Integer(9_007_199_254_740_995),
            ]
        );
    }

    #[test]
    fn window_min_max_over_text_return_the_text() {
        let cols = ci(&["v", "k"]);
        let keyed = || {
            vec![
                vec![Value::String("pear".into()), Value::Integer(1)],
                vec![Value::Null, Value::Integer(2)],
                vec![Value::String("apple".into()), Value::Integer(3)],
            ]
        };
        let order = vec![(col("k"), true)];
        let whole_frame = frame(
            "rows",
            FrameBound::UnboundedPreceding,
            FrameBound::UnboundedFollowing,
        );

        let mut rows = keyed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("max", whole_frame.clone(), order.clone()),
        );
        assert_eq!(rows[0][2], Value::String("pear".into()));

        let mut rows = keyed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", whole_frame, order.clone()),
        );
        assert_eq!(rows[0][2], Value::String("apple".into()));

        // Default frame: running extreme per row, NULL skipped.
        let mut rows = keyed();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("min", WindowFrame::default(), order),
        );
        let mins: Vec<Value> = rows.iter().map(|r| r[2].clone()).collect();
        assert_eq!(
            mins,
            vec![
                Value::String("pear".into()),
                Value::String("pear".into()),
                Value::String("apple".into()),
            ]
        );
    }

    #[test]
    fn count_expr_skips_null_arguments() {
        let cols = ci(&["v"]);
        let rows_with_null = || {
            vec![
                vec![Value::Integer(1)],
                vec![Value::Null],
                vec![Value::String("x".into())],
            ]
        };

        let mut rows = rows_with_null();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("count", whole_partition(), vec![]),
        );
        assert_eq!(rows[0][1], Value::Integer(2));

        let mut rows = rows_with_null();
        let mut star = agg_spec("count", whole_partition(), vec![]);
        star.args.clear();
        run_agg(&mut rows, &cols, &star);
        assert_eq!(rows[0][1], Value::Integer(3));

        let mut rows = rows_with_null();
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("count", WindowFrame::default(), vec![]),
        );
        assert_eq!(rows[2][1], Value::Integer(2));
    }

    #[test]
    fn first_and_last_value() {
        let cols = ci(&["v"]);
        let f = frame(
            "rows",
            FrameBound::UnboundedPreceding,
            FrameBound::UnboundedFollowing,
        );

        let mut rows = rows_v(&[7, 8, 9]);
        let fv = agg_spec("first_value", f.clone(), vec![]);
        run_agg(&mut rows, &cols, &fv);
        assert_eq!(rows[2][1].as_f64().unwrap() as i64, 7);

        let mut rows = rows_v(&[7, 8, 9]);
        let lv = agg_spec("last_value", f, vec![]);
        run_agg(&mut rows, &cols, &lv);
        assert_eq!(rows[0][1].as_f64().unwrap() as i64, 9);
    }

    #[test]
    fn rows_bounds_resolution() {
        let order = vec![];
        let groups = vec![];
        let f = frame("rows", FrameBound::Preceding(1), FrameBound::Following(1));
        // Middle of a 5-row partition → window [pos-1, pos+1].
        assert_eq!(
            evaluate_v_frame_bounds(&f, 2, 5, &order, &groups, true),
            Some((1, 3))
        );
        // First row clamps the preceding bound to 0.
        assert_eq!(
            evaluate_v_frame_bounds(&f, 0, 5, &order, &groups, true),
            Some((0, 1))
        );
        // Last row clamps the following bound to len-1.
        assert_eq!(
            evaluate_v_frame_bounds(&f, 4, 5, &order, &groups, true),
            Some((3, 4))
        );
    }

    #[test]
    fn range_bounds_expand_over_peers() {
        // RANGE with CURRENT ROW spans the whole peer group of equal keys.
        let order = vec![Value::Integer(10), Value::Integer(10), Value::Integer(20)];
        let f = frame(
            "range",
            FrameBound::UnboundedPreceding,
            FrameBound::CurrentRow,
        );
        // pos 0 (key 10) → end extends across both 10s.
        assert_eq!(
            evaluate_v_frame_bounds(&f, 0, 3, &order, &[], true),
            Some((0, 1))
        );
        // pos 2 (key 20) → spans everything up to and including itself.
        assert_eq!(
            evaluate_v_frame_bounds(&f, 2, 3, &order, &[], true),
            Some((0, 2))
        );
    }

    #[test]
    fn groups_bounds_resolution() {
        // Peer groups: [g0, g0, g1, g2]. GROUPS 1 PRECEDING → CURRENT ROW at
        // pos 2 (group 1) covers groups 0..=1 → indices 0..=2.
        let peer_groups = vec![0usize, 0, 1, 2];
        let order = vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3),
        ];
        let f = frame("groups", FrameBound::Preceding(1), FrameBound::CurrentRow);
        assert_eq!(
            evaluate_v_frame_bounds(&f, 2, 4, &order, &peer_groups, true),
            Some((0, 2))
        );
    }

    #[test]
    fn inverted_groups_frames_return_empty_without_underflow() {
        let peer_groups = vec![0usize, 0, 1, 2];
        let order = vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3),
        ];
        for (f, pos) in [
            (
                frame("groups", FrameBound::Following(1), FrameBound::CurrentRow),
                0,
            ),
            (
                frame("groups", FrameBound::Following(2), FrameBound::Following(1)),
                0,
            ),
            (
                frame("groups", FrameBound::CurrentRow, FrameBound::Preceding(1)),
                2,
            ),
            (
                frame("groups", FrameBound::Preceding(2), FrameBound::Preceding(1)),
                0,
            ),
            (
                frame("groups", FrameBound::Following(2), FrameBound::Following(3)),
                2,
            ),
        ] {
            assert_eq!(
                evaluate_v_frame_bounds(&f, pos, 4, &order, &peer_groups, true),
                None
            );
        }

        let cols = ci(&["v"]);
        let inverted = frame("groups", FrameBound::Following(1), FrameBound::CurrentRow);
        for (func, with_arg, expected) in [
            ("count", false, Value::Integer(0)),
            ("count", true, Value::Integer(0)),
            ("sum", true, Value::Null),
            ("avg", true, Value::Null),
            ("min", true, Value::Null),
            ("max", true, Value::Null),
            ("first_value", true, Value::Null),
            ("last_value", true, Value::Null),
        ] {
            let mut rows = rows_v(&[1, 1, 2, 3]);
            let mut spec = agg_spec(func, inverted.clone(), vec![(col("v"), true)]);
            if !with_arg {
                spec.args.clear();
            }
            run_agg(&mut rows, &cols, &spec);
            assert!(
                rows.iter().all(|r| r[1] == expected),
                "inverted GROUPS {func} must yield {expected:?}"
            );
        }
    }

    #[test]
    fn u64_max_following_bounds_saturate_without_overflow() {
        let peer_groups = vec![0usize, 0, 1, 2];
        let order = vec![
            Value::Integer(1),
            Value::Integer(1),
            Value::Integer(2),
            Value::Integer(3),
        ];

        assert_eq!(
            evaluate_v_frame_bounds(
                &frame(
                    "rows",
                    FrameBound::CurrentRow,
                    FrameBound::Following(u64::MAX)
                ),
                1,
                4,
                &order,
                &[],
                true,
            ),
            Some((1, 3))
        );
        assert_eq!(
            evaluate_v_frame_bounds(
                &frame(
                    "rows",
                    FrameBound::Following(u64::MAX),
                    FrameBound::Following(u64::MAX),
                ),
                1,
                4,
                &order,
                &[],
                true,
            ),
            None
        );

        assert_eq!(
            evaluate_v_frame_bounds(
                &frame(
                    "groups",
                    FrameBound::CurrentRow,
                    FrameBound::Following(u64::MAX),
                ),
                0,
                4,
                &order,
                &peer_groups,
                true,
            ),
            Some((0, 3))
        );
        assert_eq!(
            evaluate_v_frame_bounds(
                &frame(
                    "groups",
                    FrameBound::Following(u64::MAX),
                    FrameBound::Following(u64::MAX),
                ),
                0,
                4,
                &order,
                &peer_groups,
                true,
            ),
            None
        );

        let cols = ci(&["v"]);
        let mut rows = rows_v(&[10, 10, 20, 30]);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec(
                "sum",
                frame(
                    "groups",
                    FrameBound::CurrentRow,
                    FrameBound::Following(u64::MAX),
                ),
                vec![(col("v"), true)],
            ),
        );
        let sums: Vec<i64> = rows
            .iter()
            .map(|r| match r[1] {
                Value::Integer(n) => n,
                ref other => panic!("expected integer sum, got {other:?}"),
            })
            .collect();
        assert_eq!(sums, vec![70, 70, 50, 30]);

        let mut rows = rows_v(&[10, 10, 20, 30]);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec(
                "count",
                frame(
                    "rows",
                    FrameBound::Following(u64::MAX),
                    FrameBound::Following(u64::MAX),
                ),
                vec![(col("v"), true)],
            ),
        );
        assert!(rows.iter().all(|r| r[1] == Value::Integer(0)));
    }

    #[test]
    fn range_desc_same_side_and_null_nan_peers() {
        let desc_order = vec![
            Value::Integer(50),
            Value::Integer(40),
            Value::Integer(30),
            Value::Integer(20),
            Value::Integer(10),
        ];
        let around = frame(
            "range",
            FrameBound::Preceding(10),
            FrameBound::Following(10),
        );
        assert_eq!(
            evaluate_v_frame_bounds(&around, 0, 5, &desc_order, &[], false),
            Some((0, 1))
        );
        assert_eq!(
            evaluate_v_frame_bounds(&around, 2, 5, &desc_order, &[], false),
            Some((1, 3))
        );

        let p_to_p = frame(
            "range",
            FrameBound::Preceding(20),
            FrameBound::Preceding(10),
        );
        assert_eq!(
            evaluate_v_frame_bounds(&p_to_p, 0, 5, &desc_order, &[], false),
            None
        );
        assert_eq!(
            evaluate_v_frame_bounds(&p_to_p, 3, 5, &desc_order, &[], false),
            Some((1, 2))
        );

        let f_to_f = frame(
            "range",
            FrameBound::Following(10),
            FrameBound::Following(20),
        );
        assert_eq!(
            evaluate_v_frame_bounds(&f_to_f, 1, 5, &desc_order, &[], false),
            Some((2, 3))
        );
        assert_eq!(
            evaluate_v_frame_bounds(&f_to_f, 4, 5, &desc_order, &[], false),
            None
        );

        let cols = ci(&["v"]);
        let mut rows = rows_v(&[50, 40, 30, 20, 10]);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("sum", around.clone(), vec![(col("v"), false)]),
        );
        assert_eq!(
            rows.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![
                Value::Integer(90),
                Value::Integer(120),
                Value::Integer(90),
                Value::Integer(60),
                Value::Integer(30),
            ]
        );

        let mut rows = rows_v(&[50, 40, 30, 20, 10]);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("sum", p_to_p, vec![(col("v"), false)]),
        );
        assert_eq!(
            rows.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![
                Value::Null,
                Value::Integer(50),
                Value::Integer(90),
                Value::Integer(70),
                Value::Integer(50),
            ]
        );

        let mut rows = rows_v(&[50, 40, 30, 20, 10]);
        run_agg(
            &mut rows,
            &cols,
            &agg_spec("sum", f_to_f, vec![(col("v"), false)]),
        );
        assert_eq!(
            rows.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![
                Value::Integer(70),
                Value::Integer(50),
                Value::Integer(30),
                Value::Integer(10),
                Value::Null,
            ]
        );

        // NULL and NaN peers stay isolated from finite neighbors under RANGE offsets.
        let mut peer_rows = vec![
            vec![Value::Float(f64::NAN)],
            vec![Value::Float(f64::NAN)],
            vec![Value::Integer(20)],
            vec![Value::Null],
            vec![Value::Null],
        ];
        let mut cnt_spec = agg_spec("count", around, vec![(col("v"), true)]);
        cnt_spec.args.clear();
        run_agg(&mut peer_rows, &cols, &cnt_spec);
        assert_eq!(
            peer_rows.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            vec![
                Value::Integer(2),
                Value::Integer(2),
                Value::Integer(1),
                Value::Integer(2),
                Value::Integer(2),
            ]
        );
    }
}
