// SPDX-License-Identifier: BUSL-1.1

//! Alias method for O(N) setup, O(1) weighted random selection.
//!
//! The alias method (Vose's algorithm) preprocesses a weight distribution
//! into two parallel arrays such that each pick requires exactly one random
//! number and one comparison — O(1) per pick regardless of distribution size.
//!
//! Reference: M. D. Vose, "A Linear Algorithm for Generating Random Numbers
//! with a Given Distribution" (IEEE Trans. Software Eng., 1991).

use super::csprng::SeedableRng;

/// Precomputed alias table for O(1) weighted random sampling.
///
/// After `new()` (O(N) setup), each `sample()` call is O(1).
/// Supports sampling with or without replacement.
#[derive(Debug)]
pub struct AliasTable {
    /// Probability threshold for each slot: if random < prob[i], pick i, else pick alias[i].
    prob: Vec<f64>,
    /// Alias index for each slot.
    alias: Vec<usize>,
    /// Original validated non-negative weights (used for Efraimidis-Spirakis sampling without replacement).
    weights: Vec<f64>,
    /// Number of items.
    n: usize,
}

impl AliasTable {
    /// Build an alias table from non-negative finite weights.
    ///
    /// Weights do not need to sum to 1 — they are normalized internally.
    /// Zero-weight items are never selected. All weights must be finite and non-negative.
    ///
    /// Returns `None` if weights are empty, contain negative/non-finite values, or sum to zero.
    pub fn new(weights: &[f64]) -> Option<Self> {
        let n = weights.len();
        if n == 0 || weights.iter().any(|w| !w.is_finite() || *w < 0.0) {
            return None;
        }

        let total: f64 = weights.iter().sum();
        if !total.is_finite() || total <= 0.0 {
            return None;
        }

        // Normalize so that each probability is scaled to n * (w_i / total).
        let scale = n as f64 / total;
        let mut scaled: Vec<f64> = weights.iter().map(|w| w * scale).collect();

        let mut prob = vec![0.0f64; n];
        let mut alias = vec![0usize; n];

        // Partition into small (< 1) and large (>= 1) groups.
        let mut small: Vec<usize> = Vec::new();
        let mut large: Vec<usize> = Vec::new();

        for (i, &s) in scaled.iter().enumerate() {
            if s < 1.0 {
                small.push(i);
            } else {
                large.push(i);
            }
        }

        // Vose's algorithm: pair small items with large items.
        while let (Some(s), Some(&l)) = (small.pop(), large.last()) {
            prob[s] = scaled[s];
            alias[s] = l;
            scaled[l] -= 1.0 - scaled[s];

            if scaled[l] < 1.0 {
                large.pop();
                small.push(l);
            }
        }

        // Remaining items get probability 1.0 (numerical precision cleanup).
        for &l in &large {
            prob[l] = 1.0;
        }
        for &s in &small {
            prob[s] = 1.0;
        }

        Some(Self {
            prob,
            alias,
            weights: weights.to_vec(),
            n,
        })
    }

    /// Sample one index (O(1) per call).
    pub fn sample(&self, rng: &mut SeedableRng) -> usize {
        let i = rng.gen_range(self.n as u64) as usize;
        let u = rng.gen_f64();
        if u < self.prob[i] { i } else { self.alias[i] }
    }

    /// Sample up to `count` positive-weight indices without replacement using
    /// Efraimidis-Spirakis weighted reservoir keys (`ln(w) - ln(-ln(u))`).
    ///
    /// Zero-weight items are never selected.
    pub fn sample_without_replacement(&self, rng: &mut SeedableRng, count: usize) -> Vec<usize> {
        if count == 0 {
            return Vec::new();
        }
        let mut keyed: Vec<(f64, usize)> = self
            .weights
            .iter()
            .enumerate()
            .filter(|&(_, &w)| w > 0.0)
            .map(|(idx, &w)| {
                let raw = rng.gen_f64();
                let u = if raw == 0.0 { 0.5_f64.powi(54) } else { raw };
                let key = w.ln() - (-u.ln()).ln();
                (key, idx)
            })
            .collect();
        keyed.sort_unstable_by(|a, b| {
            nodedb_types::numeric_cmp::cmp_f64_desc(a.0, b.0).then_with(|| a.1.cmp(&b.1))
        });
        keyed.into_iter().take(count).map(|(_, idx)| idx).collect()
    }

    /// Sample `count` indices with replacement (same index can appear multiple times).
    pub fn sample_with_replacement(&self, rng: &mut SeedableRng, count: usize) -> Vec<usize> {
        (0..count).map(|_| self.sample(rng)).collect()
    }

    /// Number of items in the distribution.
    pub fn len(&self) -> usize {
        self.n
    }

    /// Whether the table is empty.
    pub fn is_empty(&self) -> bool {
        self.n == 0
    }
}

#[cfg(test)]
#[path = "alias_tests.rs"]
mod tests;
