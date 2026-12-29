// SPDX-License-Identifier: BUSL-1.1

//! Exact order-preserving encoding for the numbers of a sort column.
//!
//! Integers and floats share one encoding, ordered by numeric value. A number
//! encodes as two parts, compared in order:
//!
//! - the greatest f64 at or below the value, as 8 order-preserving bytes;
//! - the integer residual above that f64, as 2 big-endian bytes.
//!
//! A float is its own floor, so its residual is 0. An integer whose magnitude
//! exceeds 2^53 can fall between two f64 values. Its floor is the f64 below it
//! and the residual holds the exact remainder. No cast rounds a value.
//!
//! Two values with different floors order by floor: the value with the lower
//! floor is below the next f64, which is at or below the other value. Two
//! values with one floor order by residual. So byte order is numeric order.
//!
//! Equal numbers encode equal: 11 and 11.0 give the same bytes, and so do
//! -0.0 and +0.0. Every NaN encodes as one value above +infinity.

/// Bytes in an encoded number.
pub const NUMBER_LEN: usize = 10;

/// Top bit of an f64 bit pattern.
const SIGN_BIT: u64 = 1 << 63;

/// 2^64. Every integer this module encodes has a magnitude at or below it.
const WHOLE_LIMIT: f64 = 18_446_744_073_709_551_616.0;

/// A number read back from its encoding.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum SortNumber {
    /// A whole number with a magnitude at or below 2^64, from an integer or a float.
    Whole(i128),
    /// Any other float: a fraction, a whole number past 2^64, an infinity, or NaN.
    Float(f64),
}

/// Encode a signed integer.
pub fn encode_i64(value: i64) -> [u8; NUMBER_LEN] {
    encode_integer(i128::from(value))
}

/// Encode an unsigned integer.
pub fn encode_u64(value: u64) -> [u8; NUMBER_LEN] {
    encode_integer(i128::from(value))
}

/// Encode a float.
pub fn encode_f64(value: f64) -> [u8; NUMBER_LEN] {
    pack(value, 0)
}

/// Encode a `Decimal` in the shared numeric order with integers and floats.
///
/// A whole decimal with magnitude at most `2^64` takes the exact integer
/// encoding (`encode_integer`), so `9.00`, `9`, and `9.0`, as well as
/// `u64::MAX`, produce byte-identical keys without rounding. A fractional
/// decimal with magnitude between `2^53` and `2^64` floors to its integer
/// value so `f64` rounding never sorts a value past the next integer. Any
/// other fractional decimal or value past `2^64` uses its `f64` encoding.
pub fn encode_decimal(value: rust_decimal::Decimal) -> [u8; NUMBER_LEN] {
    use rust_decimal::prelude::ToPrimitive;
    const F64_EXACT_INT_LIMIT: u128 = 1u128 << 53;
    const WHOLE_INT_LIMIT: u128 = 1u128 << 64;

    if value.fract().is_zero()
        && let Some(whole) = value.to_i128()
        && whole.unsigned_abs() <= WHOLE_INT_LIMIT
    {
        return encode_integer(whole);
    }
    if let Some(floored) = value.floor().to_i128() {
        let abs = floored.unsigned_abs();
        if (F64_EXACT_INT_LIMIT..=WHOLE_INT_LIMIT).contains(&abs) {
            return encode_integer(floored);
        }
    }
    encode_f64(value.to_f64().unwrap_or(f64::NAN))
}

/// Encode a JSON number by its exact value.
pub fn encode_json_number(value: &serde_json::Number) -> [u8; NUMBER_LEN] {
    match (value.as_i64(), value.as_u64()) {
        (Some(i), _) => encode_i64(i),
        (None, Some(u)) => encode_u64(u),
        // A number that is neither i64 nor u64 is an f64, so `as_f64` is `Some`.
        (None, None) => encode_f64(value.as_f64().unwrap_or(f64::NAN)),
    }
}

/// Decode bytes written by this module. `None` for bytes no value encodes to.
pub fn decode(bytes: &[u8; NUMBER_LEN]) -> Option<SortNumber> {
    let (floor_bytes, residual_bytes) = bytes.split_first_chunk::<8>()?;
    let residual_bytes: &[u8; 2] = residual_bytes.try_into().ok()?;
    let floor = f64_from_order_bits(u64::from_be_bytes(*floor_bytes));
    let residual = u16::from_be_bytes(*residual_bytes);

    if floor.fract() == 0.0 && floor.abs() <= WHOLE_LIMIT {
        // The guard bounds `floor` to an exact i128, so the cast is exact.
        return Some(SortNumber::Whole(floor as i128 + i128::from(residual)));
    }
    (residual == 0).then_some(SortNumber::Float(floor))
}

/// Encode an integer with a magnitude at or below 2^64.
fn encode_integer(value: i128) -> [u8; NUMBER_LEN] {
    let floor = floor_f64(value);
    // `floor` is whole and at most 2^64 in magnitude, so the cast is exact.
    let residual = value - floor as i128;
    // The residual is below the spacing of f64 values at `floor`. That spacing
    // is at most 2^11 for magnitudes up to 2^64, so it fits in a u16.
    pack(floor, residual as u16)
}

/// The greatest f64 at or below `value`.
fn floor_f64(value: i128) -> f64 {
    // The conversion rounds to nearest, so it can land one f64 above `value`.
    let nearest = value as f64;
    if nearest as i128 > value {
        nearest.next_down()
    } else {
        nearest
    }
}

fn pack(floor: f64, residual: u16) -> [u8; NUMBER_LEN] {
    let mut out = [0u8; NUMBER_LEN];
    out[..8].copy_from_slice(&order_bits(canonical(floor)).to_be_bytes());
    out[8..].copy_from_slice(&residual.to_be_bytes());
    out
}

/// One bit pattern per numeric value: a single NaN, and +0.0 for both zeros.
fn canonical(value: f64) -> f64 {
    if value.is_nan() {
        f64::NAN
    } else if value == 0.0 {
        0.0
    } else {
        value
    }
}

/// Map f64 bits to u64 so unsigned order matches numeric order.
fn order_bits(value: f64) -> u64 {
    let bits = value.to_bits();
    if bits & SIGN_BIT == 0 {
        bits ^ SIGN_BIT
    } else {
        !bits
    }
}

fn f64_from_order_bits(encoded: u64) -> f64 {
    if encoded & SIGN_BIT != 0 {
        f64::from_bits(encoded ^ SIGN_BIT)
    } else {
        f64::from_bits(!encoded)
    }
}

#[cfg(test)]
#[path = "number_tests.rs"]
mod tests;
