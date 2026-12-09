// SPDX-License-Identifier: Apache-2.0

//! Order-preserving 64-bit encoding/decoding for IEEE 754 `f64` payload keys.

/// Encode `f` into total-ordered `u64` bits.
///
/// `-0.0` normalizes to `0.0`. Negative floats flip all bits so smaller values
/// compare smaller as unsigned integers; non-negative floats flip the sign bit
/// so they sort above negatives. Every `NaN` maps to `u64::MAX`.
pub fn encode_total_order_f64(f: f64) -> u64 {
    if f.is_nan() {
        return u64::MAX;
    }
    let bits = if f == 0.0 {
        0.0_f64.to_bits()
    } else {
        f.to_bits()
    };
    if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

/// Decode an encoded key produced by [`encode_total_order_f64`] back to `f64`.
pub fn decode_total_order_f64(encoded: u64) -> f64 {
    if encoded == u64::MAX {
        return f64::NAN;
    }
    let bits = if (encoded >> 63) != 0 {
        encoded ^ (1u64 << 63)
    } else {
        !encoded
    };
    f64::from_bits(bits)
}
