// SPDX-License-Identifier: Apache-2.0

//! String-dim hashing helper shared between curve normalization and
//! tile-index bucketing.
//!
//! Both [`super::normalize`] (when projecting `String` coords onto a
//! space-filling curve) and [`crate::tile::layout`] (when bucketing
//! `String` coords into tile indices) need a stable deterministic mapping
//! from a string to an integer. Centralising it here keeps their
//! assignments identical across runs and restarts.

/// Deterministic 64-bit FNV-1a + `fmix64` finalizer for string coordinates.
fn hash_string_64(s: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325_u64;
    for &b in s.as_bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0100_0000_01b3_u64);
    }
    nodedb_types::array_route::fmix64(hash)
}

/// Hash `s` into the range `[0, bound]` (inclusive) by masking with
/// `bound`. Caller passes `bound = (1 << bits) - 1` for power-of-two
/// curve buckets, or `extent - 1` style values for tile bucketing
/// (where `bound + 1` is a power of two); for arbitrary `bound`,
/// callers should use [`hash_string_modulo`] instead.
pub fn hash_string_masked(s: &str, bound: u64) -> u64 {
    if bound == 0 {
        0
    } else {
        hash_string_64(s) & bound
    }
}

/// Hash `s` into `[0, modulus)` via modulo. Used by tile-index
/// bucketing where the extent isn't necessarily a power of two.
pub fn hash_string_modulo(s: &str, modulus: u64) -> u64 {
    if modulus <= 1 {
        0
    } else {
        hash_string_64(s) % modulus
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn masked_hash_within_bound() {
        let bound = 0xFFu64;
        for i in 0..32 {
            let s = format!("k{i}");
            assert!(hash_string_masked(&s, bound) <= bound);
        }
    }

    #[test]
    fn modulo_hash_within_modulus() {
        let m = 7u64;
        for i in 0..32 {
            let s = format!("k{i}");
            assert!(hash_string_modulo(&s, m) < m);
        }
    }

    #[test]
    fn zero_modulus_returns_zero() {
        assert_eq!(hash_string_modulo("x", 0), 0);
        assert_eq!(hash_string_modulo("x", 1), 0);
    }

    #[test]
    fn hashes_are_deterministic_across_repeated_calls() {
        let inputs = ["", "alpha", "chrom:1", "tenant_a/region_2", "日本語"];
        for s in inputs {
            let expected_masked = hash_string_64(s) & 0xFFFF;
            let expected_mod = hash_string_64(s) % 131;
            for _ in 0..8 {
                assert_eq!(hash_string_masked(s, 0xFFFF), expected_masked);
                assert_eq!(hash_string_modulo(s, 131), expected_mod);
            }
        }
        assert_ne!(hash_string_64("alpha"), hash_string_64("beta"));
    }
}
