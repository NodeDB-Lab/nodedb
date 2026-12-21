// SPDX-License-Identifier: BUSL-1.1

//! The counter value an `INCR_FLOAT` stores once a declared column rule has
//! fitted the image it computed.

use nodedb_query::msgpack_scan::{KvBodyShape, kv_body_shape, kv_body_to_row};
use nodedb_types::Value;

/// The counter value the image `fitted` stores.
///
/// `value` and `computed` are what `INCR_FLOAT` computed. `fitted` is the
/// image a declared column rule made of `computed`, such as a `DECIMAL(p,s)`
/// column rounding to its scale. A raw body stores the counter as its text.
/// A typed row stores it in the column whose computed cell is `value`, and
/// that column's fitted cell is read as a number. When no cell reads as a
/// number, `value` is the answer: the rule kept it.
pub fn fitted_counter_f64(value: f64, computed: &[u8], fitted: &[u8]) -> f64 {
    if kv_body_shape(fitted) == KvBodyShape::Raw {
        return std::str::from_utf8(fitted)
            .ok()
            .and_then(|text| text.trim().parse::<f64>().ok())
            .unwrap_or(value);
    }
    // Both images decode in their own shape: a plain map or a native row.
    let (Ok((Value::Object(before), _)), Ok((Value::Object(after), _))) =
        (kv_body_to_row(computed), kv_body_to_row(fitted))
    else {
        return value;
    };
    let mut moved: Vec<&String> = before
        .iter()
        .filter(|(_, cell)| matches!(cell, Value::Float(f) if *f == value))
        .map(|(name, _)| name)
        .collect();
    moved.sort();
    moved
        .into_iter()
        .filter_map(|name| after.get(name))
        .find_map(cell_f64)
        .unwrap_or(value)
}

/// A stored numeric cell as `f64`. A decimal cell is the typed decimal or
/// its text.
fn cell_f64(cell: &Value) -> Option<f64> {
    match cell {
        Value::Float(f) => Some(*f),
        Value::Integer(i) => Some(*i as f64),
        Value::String(text) => text.trim().parse().ok(),
        Value::Decimal(d) => d.to_string().parse().ok(),
        _ => None,
    }
}

#[cfg(test)]
#[path = "counter_refit_tests.rs"]
mod tests;
