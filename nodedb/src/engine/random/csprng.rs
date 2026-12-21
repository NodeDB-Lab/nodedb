// SPDX-License-Identifier: BUSL-1.1

//! Seedable CSPRNG wrapper for provably fair random selection.
//!
//! Uses `rand::rngs::StdRng` (ChaCha-based) with optional seed.
//! When a seed is provided, the same seed + same data produces the same result.
//! When no seed is provided, uses OS entropy.

use rand::RngExt;
use rand::rngs::StdRng;

/// Seedable random number generator.
///
/// Wraps `StdRng` (ChaCha-based CSPRNG). Either seeded deterministically
/// from a string (for provably fair draws) or from OS entropy.
pub struct SeedableRng {
    inner: StdRng,
}

impl SeedableRng {
    /// Create from OS entropy (non-deterministic).
    pub fn from_entropy() -> Self {
        use rand::SeedableRng as _;
        Self {
            inner: StdRng::from_rng(&mut rand::rng()),
        }
    }

    /// Create from a string seed (deterministic).
    ///
    /// The seed string is hashed with SHA-256 to produce 32 bytes for StdRng.
    /// Same seed → same sequence of random numbers. Suitable for provably
    /// fair draws where the seed is revealed after the fact.
    pub fn from_seed_str(seed: &str) -> Self {
        use sha2::{Digest, Sha256};

        let hash = Sha256::digest(seed.as_bytes());
        let mut seed_bytes = [0u8; 32];
        seed_bytes.copy_from_slice(&hash);

        use rand::SeedableRng as _;
        Self {
            inner: StdRng::from_seed(seed_bytes),
        }
    }

    /// Generate a random u64 in [0, upper_exclusive).
    pub fn gen_range(&mut self, upper_exclusive: u64) -> u64 {
        self.inner.random_range(0..upper_exclusive)
    }

    /// Generate a random f64 in [0.0, 1.0).
    pub fn gen_f64(&mut self) -> f64 {
        self.inner.random::<f64>()
    }
}

#[cfg(test)]
#[path = "csprng_tests.rs"]
mod tests;
