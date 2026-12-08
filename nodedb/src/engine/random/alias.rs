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
        keyed.sort_unstable_by(|a, b| b.0.total_cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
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
mod tests {
    use super::*;

    #[test]
    fn uniform_distribution() {
        let weights = vec![1.0, 1.0, 1.0, 1.0];
        let table = AliasTable::new(&weights).unwrap();
        assert_eq!(table.len(), 4);

        let mut rng = SeedableRng::from_seed_str("uniform-test");
        let mut counts = [0u32; 4];
        let n = 10_000;
        for _ in 0..n {
            counts[table.sample(&mut rng)] += 1;
        }

        // Each should be roughly 2500 ± 300.
        for (i, &c) in counts.iter().enumerate() {
            assert!(
                c > 2000 && c < 3000,
                "item {i} sampled {c} times, expected ~2500"
            );
        }
    }

    #[test]
    fn skewed_distribution() {
        // Item 0 has 90% weight, item 1 has 10%.
        let weights = vec![9.0, 1.0];
        let table = AliasTable::new(&weights).unwrap();

        let mut rng = SeedableRng::from_seed_str("skewed-test");
        let mut counts = [0u32; 2];
        let n = 10_000;
        for _ in 0..n {
            counts[table.sample(&mut rng)] += 1;
        }

        // Item 0 should be ~9000, item 1 ~1000.
        assert!(counts[0] > 8000, "item 0: {}", counts[0]);
        assert!(counts[1] > 500, "item 1: {}", counts[1]);
    }

    #[test]
    fn zero_weight_never_selected() {
        let weights = vec![0.0, 1.0, 0.0, 1.0];
        let table = AliasTable::new(&weights).unwrap();

        let mut rng = SeedableRng::from_seed_str("zero-test");
        for _ in 0..1000 {
            let idx = table.sample(&mut rng);
            assert!(idx == 1 || idx == 3, "got zero-weight index {idx}");
        }
    }

    #[test]
    fn all_zero_returns_none() {
        assert!(AliasTable::new(&[0.0, 0.0]).is_none());
        assert!(AliasTable::new(&[]).is_none());
    }

    #[test]
    fn without_replacement() {
        let weights = vec![1.0, 1.0, 1.0, 1.0, 1.0];
        let table = AliasTable::new(&weights).unwrap();
        let mut rng = SeedableRng::from_seed_str("no-replace");

        let selected = table.sample_without_replacement(&mut rng, 3);
        assert_eq!(selected.len(), 3);

        // No duplicates.
        let set: std::collections::HashSet<usize> = selected.iter().copied().collect();
        assert_eq!(set.len(), 3);
    }

    #[test]
    fn without_replacement_all() {
        let weights = vec![1.0, 1.0, 1.0];
        let table = AliasTable::new(&weights).unwrap();
        let mut rng = SeedableRng::from_seed_str("all");

        let selected = table.sample_without_replacement(&mut rng, 10); // More than n.
        assert_eq!(selected.len(), 3);
    }

    #[test]
    fn with_replacement_allows_duplicates() {
        let weights = vec![1.0]; // Only one item.
        let table = AliasTable::new(&weights).unwrap();
        let mut rng = SeedableRng::from_seed_str("replace");

        let selected = table.sample_with_replacement(&mut rng, 5);
        assert_eq!(selected.len(), 5);
        assert!(selected.iter().all(|&i| i == 0));
    }

    #[test]
    fn deterministic_with_seed() {
        let weights = vec![1.0, 2.0, 3.0, 4.0];
        let table = AliasTable::new(&weights).unwrap();

        let mut rng1 = SeedableRng::from_seed_str("deterministic");
        let mut rng2 = SeedableRng::from_seed_str("deterministic");

        let seq1: Vec<usize> = (0..20).map(|_| table.sample(&mut rng1)).collect();
        let seq2: Vec<usize> = (0..20).map(|_| table.sample(&mut rng2)).collect();

        assert_eq!(seq1, seq2);
    }

    #[test]
    fn invalid_weights_return_none() {
        assert!(AliasTable::new(&[f64::NAN, 1.0]).is_none());
        assert!(AliasTable::new(&[f64::INFINITY, 1.0]).is_none());
        assert!(AliasTable::new(&[f64::NEG_INFINITY, 1.0]).is_none());
        assert!(AliasTable::new(&[-1.0, 2.0]).is_none());
        assert!(AliasTable::new(&[1e308, 1e308]).is_none());
    }

    #[test]
    fn without_replacement_respects_weights_above_half_n() {
        let weights = vec![1.0, 100.0, 1000.0];
        let table = AliasTable::new(&weights).unwrap();
        let mut rng = SeedableRng::from_seed_str("es-above-half");
        let mut counts = [0u32; 3];
        for _ in 0..500 {
            let pick = table.sample_without_replacement(&mut rng, 2);
            assert_eq!(pick.len(), 2);
            assert_ne!(pick[0], pick[1]);
            for idx in pick {
                counts[idx] += 1;
            }
        }
        assert!(counts[2] > 450, "weight 1000 item count={}", counts[2]);
        assert!(counts[1] > counts[0] * 10, "counts={counts:?}");
    }

    #[test]
    fn without_replacement_skips_zero_weight_items() {
        let table = AliasTable::new(&[0.0, 5.0, 0.0, 1.0]).unwrap();
        let mut rng = SeedableRng::from_seed_str("es-zero");
        let picked = table.sample_without_replacement(&mut rng, 4);
        assert_eq!(picked.len(), 2);
        assert!(picked.iter().all(|&i| i == 1 || i == 3), "{picked:?}");
    }
}
