// SPDX-License-Identifier: Apache-2.0

//! Numeric comparison for a `DECIMAL` column's MessagePack cells.
//!
//! A `DECIMAL` cell is the decimal ext, except an integral one above
//! `i64::MAX`, which is a `uint64`. A cell written as decimal text also
//! reads as its decimal here. [`compare_field_bytes`] orders text by its
//! bytes, so `10` sorts before `9` there. A caller that knows the column is
//! `DECIMAL` compares through here.

use std::cmp::Ordering;
use std::str::FromStr;

use rust_decimal::Decimal;

use crate::numeric_cmp::{Numeric, cmp_numeric_total};

use super::compare::{RANK_NUMBER, cell_type_rank, compare_field_bytes};
use super::reader::{read_f64, read_integer, read_numeric, read_str};

/// The decimal a MessagePack cell at `offset` stands for: the decimal ext, a
/// decimal string, an integer, or a finite float. `None` for any other cell.
pub fn decimal_reading(buf: &[u8], offset: usize) -> Option<Decimal> {
    if let Some(nodedb_types::Value::Decimal(d)) = super::reader::read_value(buf, offset) {
        return Some(d);
    }
    if let Some(text) = read_str(buf, offset) {
        return Decimal::from_str(text.trim())
            .or_else(|_| Decimal::from_scientific(text.trim()))
            .ok();
    }
    if let Some(integer) = read_integer(buf, offset) {
        return Decimal::try_from_i128_with_scale(integer, 0).ok();
    }
    read_f64(buf, offset).and_then(|float| Decimal::try_from(float).ok())
}

fn effective_rank(buf: &[u8], offset: usize, is_decimal: bool) -> Option<u8> {
    if is_decimal {
        Some(RANK_NUMBER)
    } else {
        cell_type_rank(buf, offset)
    }
}

/// Order two `DECIMAL` cells by the numbers they stand for.
///
/// Every cell with a [`decimal_reading`] keeps the numeric type rank even when
/// paired with a non-decimal cell (`NaN`, `±Inf`, overflow text, or non-numeric
/// values), preserving a strict total order across mixed inputs.
pub fn compare_decimal_field_bytes(
    a_buf: &[u8],
    a_range: (usize, usize),
    b_buf: &[u8],
    b_range: (usize, usize),
) -> Ordering {
    let a_dec = decimal_reading(a_buf, a_range.0);
    let b_dec = decimal_reading(b_buf, b_range.0);
    if let (Some(a), Some(b)) = (a_dec, b_dec) {
        return a.cmp(&b);
    }

    let Some(a_rank) = effective_rank(a_buf, a_range.0, a_dec.is_some()) else {
        return compare_field_bytes(a_buf, a_range, b_buf, b_range);
    };
    let Some(b_rank) = effective_rank(b_buf, b_range.0, b_dec.is_some()) else {
        return compare_field_bytes(a_buf, a_range, b_buf, b_range);
    };

    if a_rank != b_rank {
        return a_rank.cmp(&b_rank);
    }
    if a_rank != RANK_NUMBER {
        return compare_field_bytes(a_buf, a_range, b_buf, b_range);
    }

    let a_num = a_dec
        .map(Numeric::Decimal)
        .or_else(|| read_numeric(a_buf, a_range.0));
    let b_num = b_dec
        .map(Numeric::Decimal)
        .or_else(|| read_numeric(b_buf, b_range.0));
    match (a_num, b_num) {
        (Some(a), Some(b)) => cmp_numeric_total(a, b),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cell(value: &serde_json::Value) -> Vec<u8> {
        nodedb_types::json_to_msgpack(value).expect("encode cell")
    }

    fn cmp(a: &serde_json::Value, b: &serde_json::Value) -> Ordering {
        let (a, b) = (cell(a), cell(b));
        compare_decimal_field_bytes(&a, (0, a.len()), &b, (0, b.len()))
    }

    /// A small decimal stored as text orders below a `uint64` one.
    #[test]
    fn text_and_uint64_cells_order_numerically() {
        let small = serde_json::json!("5");
        let mid = serde_json::json!(9_223_372_036_854_775_808_u64);
        let max = serde_json::json!(u64::MAX);
        assert_eq!(cmp(&small, &mid), Ordering::Less);
        assert_eq!(cmp(&mid, &max), Ordering::Less);
        assert_eq!(cmp(&max, &small), Ordering::Greater);
    }

    /// Two text cells order by value, not by their bytes.
    #[test]
    fn text_cells_order_by_value() {
        assert_eq!(
            cmp(&serde_json::json!("10"), &serde_json::json!("9.5")),
            Ordering::Greater
        );
        assert_eq!(
            cmp(&serde_json::json!("-2.50"), &serde_json::json!("-2.5")),
            Ordering::Equal
        );
    }

    /// A cell with no decimal reading keeps the generic rank.
    #[test]
    fn non_numeric_cell_falls_back() {
        assert_eq!(
            cmp(&serde_json::json!("abc"), &serde_json::json!("5")),
            Ordering::Greater
        );
    }

    #[test]
    fn mixed_decimal_nan_and_overflow_text_sort_is_total_and_transitive() {
        let encode_val = |v: &nodedb_types::Value| {
            nodedb_types::value_to_msgpack(v).expect("encode value")
        };
        let ordered = vec![
            encode_val(&nodedb_types::Value::Null),
            encode_val(&nodedb_types::Value::Bool(false)),
            encode_val(&nodedb_types::Value::Bool(true)),
            encode_val(&nodedb_types::Value::Float(f64::NEG_INFINITY)),
            encode_val(&nodedb_types::Value::String("2".into())),
            encode_val(&nodedb_types::Value::Integer(10)),
            encode_val(&nodedb_types::Value::Float(f64::INFINITY)),
            encode_val(&nodedb_types::Value::Float(f64::NAN)),
            encode_val(&nodedb_types::Value::String("1e100".into())),
            encode_val(&nodedb_types::Value::String("abc".into())),
        ];
        let cmp_bytes = |a: &[u8], b: &[u8]| {
            compare_decimal_field_bytes(a, (0, a.len()), b, (0, b.len()))
        };

        for (i, a) in ordered.iter().enumerate() {
            assert_eq!(cmp_bytes(a, a), Ordering::Equal);
            for (j, b) in ordered.iter().enumerate() {
                let expected = i.cmp(&j);
                assert_eq!(cmp_bytes(a, b), expected, "pair ({i}, {j})");
                assert_eq!(cmp_bytes(b, a), expected.reverse(), "reverse ({j}, {i})");
                for (k, c) in ordered.iter().enumerate() {
                    let ab = cmp_bytes(a, b);
                    let bc = cmp_bytes(b, c);
                    let ac = cmp_bytes(a, c);
                    if ab == Ordering::Less && bc == Ordering::Less {
                        assert_eq!(ac, Ordering::Less, "transitivity ({i}, {j}, {k})");
                    }
                    if ab == Ordering::Greater && bc == Ordering::Greater {
                        assert_eq!(ac, Ordering::Greater, "transitivity ({i}, {j}, {k})");
                    }
                }
            }
        }

        let mut reversed: Vec<Vec<u8>> = ordered.iter().rev().cloned().collect();
        reversed.sort_by(|a, b| cmp_bytes(a, b));
        assert_eq!(reversed, ordered);
    }

    #[test]
    fn truncated_float_orders_below_decimal_and_is_antisymmetric() {
        let truncated_f64 = [0xcb_u8];
        let dec_str = cell(&serde_json::json!("2"));
        assert_eq!(
            compare_decimal_field_bytes(&truncated_f64, (0, 1), &dec_str, (0, dec_str.len())),
            Ordering::Less
        );
        assert_eq!(
            compare_decimal_field_bytes(&dec_str, (0, dec_str.len()), &truncated_f64, (0, 1)),
            Ordering::Greater
        );
    }
}
