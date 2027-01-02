// SPDX-License-Identifier: BUSL-1.1

//! Exact order-preserving encoding for the numbers of a sort column.
//!
//! Integers, floats and decimals share one encoding, ordered by exact numeric
//! value (`cmp_numeric_total`). A number encodes as two parts, compared in
//! order:
//!
//! - the greatest f64 at or below the value, as 8 order-preserving bytes;
//! - the fractional position inside that f64 ULP (`floor((v - floor) / ulp * 2^80)`),
//!   as 10 big-endian bytes.
//!
//! A float is its own floor, so its residual is 0. An integer past 2^53 or a
//! non-dyadic `Decimal` falls strictly between its floor f64 and the next f64;
//! 80 bits of scaled ULP residual keep every distinct `i64`, `u64`, `f64` and
//! 96-bit `Decimal` apart without rounding.
//!
//! Two values with different floors order by floor: the value with the lower
//! floor is below the next f64, which is at or below the other value. Two
//! values with one floor order by residual. So byte order is numeric order.
//!
//! Equal numbers encode equal: 11, 11.0 and 11.00 give the same bytes, and so
//! do -0.0, +0.0 and -0.00. Every NaN encodes as one value above +infinity.

/// Bytes in an encoded number: 8 floor bytes plus 10 scaled-residual bytes.
pub const NUMBER_LEN: usize = 18;

/// Bytes in the scaled ULP residual.
const RESIDUAL_LEN: usize = 10;

/// Bits in the scaled ULP residual.
const RESIDUAL_BITS: u32 = 80;

/// Top bit of an f64 bit pattern.
const SIGN_BIT: u64 = 1 << 63;

/// 2^64. Every integer this module encodes has a magnitude at or below it.
const WHOLE_LIMIT: f64 = 18_446_744_073_709_551_616.0;

/// Smallest non-zero residual any 96-bit `Decimal` (`scale <= 28`) can reach
/// above an `f64`: `floor(2^80 / 5^28) = 32_451`.
const MIN_DECIMAL_RESIDUAL: u128 = (1u128 << RESIDUAL_BITS) / 5u128.pow(28);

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

/// Encode a `Decimal` in the shared exact numeric order with integers and
/// floats.
///
/// Every distinct `Decimal` (including fractional values past `2^53` and
/// 28-digit values up to `Decimal::MAX`) maps to a distinct key in exact
/// `cmp_numeric_total` order, and every `Decimal` equal to an `i64`, `u64` or
/// `f64` produces byte-identical keys.
pub fn encode_decimal(value: rust_decimal::Decimal) -> [u8; NUMBER_LEN] {
    if value.is_zero() {
        return pack(0.0, 0);
    }
    let value = value.normalize();
    let nearest = nodedb_types::decimal_float::decimal_to_f64(value);
    let floor = match nodedb_types::decimal_float::cmp_decimal_float_exact(value, nearest) {
        std::cmp::Ordering::Equal => return pack(nearest, 0),
        std::cmp::Ordering::Greater => nearest,
        std::cmp::Ordering::Less => nearest.next_down(),
    };
    let (f_ulps, u) = floor_ulps(floor);
    let scale = value.scale();
    let mantissa = value.mantissa();
    let p = (scale as i32) + u;
    let (num, denom) = if p >= 0 {
        let denom = 5u128.pow(scale) << (p as u32);
        let f_scaled = f_ulps.unsigned_abs() * denom;
        let m_abs = mantissa.unsigned_abs();
        let num = if mantissa > 0 {
            m_abs - f_scaled
        } else {
            f_scaled - m_abs
        };
        (num, denom)
    } else {
        let q = (-p) as u32;
        let denom = 5u128.pow(scale);
        let f_scaled = f_ulps.unsigned_abs() * denom;
        let m_scaled = mantissa.unsigned_abs() << q;
        let num = if mantissa > 0 {
            m_scaled - f_scaled
        } else {
            f_scaled - m_scaled
        };
        (num, denom)
    };
    pack(floor, scaled_u80(num, denom))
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
    let residual_bytes: &[u8; RESIDUAL_LEN] = residual_bytes.try_into().ok()?;
    let floor = f64_from_order_bits(u64::from_be_bytes(*floor_bytes));
    let residual = residual_from_be_bytes(residual_bytes);

    if residual == 0 {
        if floor.fract() == 0.0 && floor.abs() <= WHOLE_LIMIT {
            // The guard bounds `floor` to an exact i128, so the cast is exact.
            return Some(SortNumber::Whole(floor as i128));
        }
        return Some(SortNumber::Float(floor));
    }

    if !floor.is_finite() || floor == 0.0 || floor.is_subnormal() {
        return None;
    }

    let (_, u) = floor_ulps(floor);
    if floor.fract() == 0.0 && floor.abs() <= WHOLE_LIMIT && u > 0 {
        let frac_bits = RESIDUAL_BITS - (u as u32);
        let mask = (1u128 << frac_bits) - 1;
        if residual & mask == 0 {
            let offset = (residual >> frac_bits) as i128;
            return Some(SortNumber::Whole(floor as i128 + offset));
        }
    }

    if residual < MIN_DECIMAL_RESIDUAL {
        return None;
    }

    let frac = (residual as f64) * 2f64.powi(-(RESIDUAL_BITS as i32));
    Some(SortNumber::Float(floor + frac * 2f64.powi(u)))
}

/// Encode an integer with a magnitude at or below 2^64.
fn encode_integer(value: i128) -> [u8; NUMBER_LEN] {
    let floor = floor_f64(value);
    // `floor` is whole and at most 2^64 in magnitude, so the cast is exact.
    let diff = (value - floor as i128) as u128;
    if diff == 0 {
        return pack(floor, 0);
    }
    let (_, u) = floor_ulps(floor);
    // `|value| <= 2^64` and `diff > 0` implies `|value| > 2^53`, so `1 <= u <= 11`.
    pack(floor, diff << (RESIDUAL_BITS - u as u32))
}

/// Express a finite, non-zero, normal `floor` as `F * 2^u` where
/// `floor.next_up() == (F + 1) * 2^u`.
fn floor_ulps(floor: f64) -> (i128, i32) {
    let bits = floor.to_bits();
    let neg = (bits >> 63) != 0;
    let exp = ((bits >> 52) & 0x7ff) as i32 - 1023;
    let mant = (bits & ((1u64 << 52) - 1)) | (1u64 << 52);
    if neg && mant == (1u64 << 52) {
        (-(1i128 << 53), exp - 53)
    } else if neg {
        (-i128::from(mant), exp - 52)
    } else {
        (i128::from(mant), exp - 52)
    }
}

/// Compute `floor(num * 2^80 / denom)` for `0 <= num < denom < 2^66`.
fn scaled_u80(num: u128, denom: u128) -> u128 {
    let shifted1 = num << 40;
    let hi = shifted1 / denom;
    let rem1 = shifted1 % denom;
    let lo = (rem1 << 40) / denom;
    (hi << 40) | lo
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

fn pack(floor: f64, residual: u128) -> [u8; NUMBER_LEN] {
    let mut out = [0u8; NUMBER_LEN];
    out[..8].copy_from_slice(&order_bits(canonical(floor)).to_be_bytes());
    let res_bytes = residual.to_be_bytes();
    out[8..].copy_from_slice(&res_bytes[16 - RESIDUAL_LEN..]);
    out
}

fn residual_from_be_bytes(bytes: &[u8; RESIDUAL_LEN]) -> u128 {
    let mut buf = [0u8; 16];
    buf[16 - RESIDUAL_LEN..].copy_from_slice(bytes);
    u128::from_be_bytes(buf)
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
