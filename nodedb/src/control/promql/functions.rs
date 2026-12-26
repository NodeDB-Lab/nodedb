// SPDX-License-Identifier: BUSL-1.1

//! PromQL built-in functions.
//!
//! All functions operate on sorted sample vectors and return a scalar or
//! modified sample vector. Pure computation — no I/O.

use super::types::Sample;

/// `rate(v range-vector)` — per-second average rate of increase, counter-aware.
///
/// Handles counter resets by assuming monotonic increase with wraps.
pub fn rate(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let first = samples.first()?;
    let last = samples.last()?;
    let dt_secs = (last.timestamp_ms - first.timestamp_ms) as f64 / 1000.0;
    if !dt_secs.is_finite() || dt_secs <= 0.0 {
        return None;
    }
    // Sum increases, handling counter resets.
    let mut total_increase = 0.0;
    for i in 1..samples.len() {
        let delta = samples[i].value - samples[i - 1].value;
        if delta >= 0.0 {
            total_increase += delta;
        } else {
            // Counter reset — current value is the increase since reset.
            total_increase += samples[i].value;
        }
    }
    Some(total_increase / dt_secs)
}

/// `irate(v range-vector)` — instant rate using only the last two samples.
pub fn irate(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let prev = &samples[samples.len() - 2];
    let last = &samples[samples.len() - 1];
    let dt_secs = (last.timestamp_ms - prev.timestamp_ms) as f64 / 1000.0;
    if !dt_secs.is_finite() || dt_secs <= 0.0 {
        return None;
    }
    let delta = if last.value >= prev.value {
        last.value - prev.value
    } else {
        last.value // counter reset
    };
    Some(delta / dt_secs)
}

/// `increase(v range-vector)` — total increase over the range, counter-aware.
pub fn increase(samples: &[Sample]) -> Option<f64> {
    let r = rate(samples)?;
    let first = samples.first()?;
    let last = samples.last()?;
    let dt_secs = (last.timestamp_ms - first.timestamp_ms) as f64 / 1000.0;
    Some(r * dt_secs)
}

/// `delta(v range-vector)` — difference between first and last sample (gauge).
pub fn delta(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    Some(samples.last()?.value - samples.first()?.value)
}

/// `idelta(v range-vector)` — instant delta using last two samples.
pub fn idelta(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let prev = &samples[samples.len() - 2];
    let last = &samples[samples.len() - 1];
    Some(last.value - prev.value)
}

/// `deriv(v range-vector)` — per-second derivative via simple linear regression.
pub fn deriv(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let n = samples.len() as f64;
    let mut sum_x = 0.0;
    let mut sum_y = 0.0;
    let mut sum_xy = 0.0;
    let mut sum_x2 = 0.0;
    let t0 = samples[0].timestamp_ms as f64 / 1000.0;

    for s in samples {
        let x = s.timestamp_ms as f64 / 1000.0 - t0;
        let y = s.value;
        sum_x += x;
        sum_y += y;
        sum_xy += x * y;
        sum_x2 += x * x;
    }
    let denom = n * sum_x2 - sum_x * sum_x;
    if denom.abs() < f64::EPSILON {
        return None;
    }
    Some((n * sum_xy - sum_x * sum_y) / denom)
}

/// `predict_linear(v range-vector, t scalar)` — extrapolate value at t seconds from now.
pub fn predict_linear(samples: &[Sample], t_secs: f64) -> Option<f64> {
    let slope = deriv(samples)?;
    let last = samples.last()?;
    Some(last.value + slope * t_secs)
}

/// `avg_over_time(v range-vector)` — average value over the range.
pub fn avg_over_time(samples: &[Sample]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    let sum: f64 = samples.iter().map(|s| s.value).sum();
    Some(sum / samples.len() as f64)
}

/// `sum_over_time(v range-vector)` — sum of values over the range.
pub fn sum_over_time(samples: &[Sample]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    Some(samples.iter().map(|s| s.value).sum())
}

/// `min_over_time(v range-vector)` — minimum value over the range.
pub fn min_over_time(samples: &[Sample]) -> Option<f64> {
    samples.iter().map(|s| s.value).reduce(f64::min)
}

/// `max_over_time(v range-vector)` — maximum value over the range.
pub fn max_over_time(samples: &[Sample]) -> Option<f64> {
    samples.iter().map(|s| s.value).reduce(f64::max)
}

/// `count_over_time(v range-vector)` — number of samples in the range.
pub fn count_over_time(samples: &[Sample]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    Some(samples.len() as f64)
}

/// `quantile_over_time(scalar, v range-vector)` — φ-quantile over the range.
pub fn quantile_over_time(q: f64, samples: &[Sample]) -> Option<f64> {
    if samples.is_empty() {
        return None;
    }
    if q.is_nan() {
        return Some(f64::NAN);
    }
    if q < 0.0 {
        return Some(f64::NEG_INFINITY);
    }
    if q > 1.0 {
        return Some(f64::INFINITY);
    }
    let mut vals: Vec<f64> = samples
        .iter()
        .map(|s| s.value)
        .filter(|v| !v.is_nan())
        .collect();
    if vals.is_empty() {
        return Some(f64::NAN);
    }
    vals.sort_unstable_by(|a, b| nodedb_types::numeric_cmp::cmp_f64(*a, *b));
    let n = vals.len();
    if n == 1 {
        return Some(vals[0]);
    }
    let rank = q * (n - 1) as f64;
    let lo = (rank.floor() as usize).min(n - 1);
    let hi = (lo + 1).min(n - 1);
    let frac = rank - lo as f64;
    if lo == hi || frac == 0.0 {
        Some(vals[lo])
    } else {
        Some(vals[lo] * (1.0 - frac) + vals[hi] * frac)
    }
}

// ── Range-vector functions ────────────────────────────────────────────

/// `changes(v range-vector)` — number of times the value changed.
pub fn changes(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return Some(0.0);
    }
    let count = samples
        .windows(2)
        .filter(|w| (w[1].value - w[0].value).abs() > f64::EPSILON)
        .count();
    Some(count as f64)
}

/// `resets(v range-vector)` — number of counter resets (value decreases).
pub fn resets(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return Some(0.0);
    }
    let count = samples
        .windows(2)
        .filter(|w| w[1].value < w[0].value)
        .count();
    Some(count as f64)
}

/// `absent_over_time(v range-vector)` — returns 1 if no samples, empty otherwise.
pub fn absent_over_time(samples: &[Sample]) -> Option<f64> {
    if samples.is_empty() { Some(1.0) } else { None }
}

/// `stddev_over_time(v range-vector)` — population standard deviation.
pub fn stddev_over_time(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let mean = samples.iter().map(|s| s.value).sum::<f64>() / samples.len() as f64;
    let var = samples
        .iter()
        .map(|s| (s.value - mean).powi(2))
        .sum::<f64>()
        / samples.len() as f64;
    Some(var.sqrt())
}

/// `stdvar_over_time(v range-vector)` — population variance.
pub fn stdvar_over_time(samples: &[Sample]) -> Option<f64> {
    if samples.len() < 2 {
        return None;
    }
    let mean = samples.iter().map(|s| s.value).sum::<f64>() / samples.len() as f64;
    Some(
        samples
            .iter()
            .map(|s| (s.value - mean).powi(2))
            .sum::<f64>()
            / samples.len() as f64,
    )
}

/// `holt_winters(v range-vector, sf scalar, tf scalar)` — double exponential smoothing.
///
/// `sf` is the smoothing factor (0 < sf < 1), `tf` is the trend factor (0 < tf < 1).
pub fn holt_winters(samples: &[Sample], sf: f64, tf: f64) -> Option<f64> {
    if samples.is_empty() || sf <= 0.0 || sf >= 1.0 || tf <= 0.0 || tf >= 1.0 {
        return None;
    }
    // Initialize level and trend from first two samples.
    let mut level = samples[0].value;
    let mut trend = if samples.len() > 1 {
        samples[1].value - samples[0].value
    } else {
        0.0
    };

    for s in samples.iter().skip(1) {
        let prev_level = level;
        level = sf * s.value + (1.0 - sf) * (prev_level + trend);
        trend = tf * (level - prev_level) + (1.0 - tf) * trend;
    }
    Some(level)
}

/// Dispatch a range-vector function by name.
pub fn call_range_func(name: &str, samples: &[Sample], scalar_arg: Option<f64>) -> Option<f64> {
    match name {
        "rate" => rate(samples),
        "irate" => irate(samples),
        "increase" => increase(samples),
        "delta" => delta(samples),
        "idelta" => idelta(samples),
        "deriv" => deriv(samples),
        "predict_linear" => predict_linear(samples, scalar_arg.unwrap_or(0.0)),
        "avg_over_time" => avg_over_time(samples),
        "sum_over_time" => sum_over_time(samples),
        "min_over_time" => min_over_time(samples),
        "max_over_time" => max_over_time(samples),
        "count_over_time" => count_over_time(samples),
        "quantile_over_time" => quantile_over_time(scalar_arg.unwrap_or(0.5), samples),
        "changes" => changes(samples),
        "resets" => resets(samples),
        "absent_over_time" => absent_over_time(samples),
        "stddev_over_time" => stddev_over_time(samples),
        "stdvar_over_time" => stdvar_over_time(samples),
        _ => None,
    }
}

/// Dispatch `holt_winters` separately (needs two scalar args).
pub fn call_holt_winters(samples: &[Sample], sf: Option<f64>, tf: Option<f64>) -> Option<f64> {
    holt_winters(samples, sf.unwrap_or(0.5), tf.unwrap_or(0.5))
}

/// Check if a function name is a known range-vector function.
pub fn is_range_func(name: &str) -> bool {
    matches!(
        name,
        "rate"
            | "irate"
            | "increase"
            | "delta"
            | "idelta"
            | "deriv"
            | "predict_linear"
            | "avg_over_time"
            | "sum_over_time"
            | "min_over_time"
            | "max_over_time"
            | "count_over_time"
            | "quantile_over_time"
            | "changes"
            | "resets"
            | "absent_over_time"
            | "stddev_over_time"
            | "stdvar_over_time"
            | "holt_winters"
    )
}

#[cfg(test)]
#[path = "functions_tests.rs"]
mod tests;
