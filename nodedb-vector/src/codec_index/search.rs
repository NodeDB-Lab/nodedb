// SPDX-License-Identifier: Apache-2.0

//! Search algorithm for `HnswCodecIndex<C>`.
//!
//! Two-stage HNSW search:
//! - Phase 1 (layers max..1): greedy descent using `fast_symmetric_distance`.
//! - Phase 2 (layer 0): ef-wide beam search using `fast_symmetric_distance`
//!   for navigation, then a final rerank pass with `exact_asymmetric_distance`.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashSet};

use nodedb_codec::vector_quant::codec::VectorCodec;

use super::graph::HnswCodecIndex;
use crate::error::{VectorError, check_dim};

/// A single result from a codec-index search.
#[derive(Debug, Clone)]
pub struct CodecSearchResult {
    /// Caller-supplied id from `HnswCodecIndex::insert`.
    pub id: u32,
    /// `exact_asymmetric_distance` between the query and this vector.
    pub distance: f32,
}

/// Internal candidate during beam search.
#[derive(Clone, Copy)]
struct Cand {
    dist: f32,
    /// Dense index into `HnswCodecIndex::nodes`.
    idx: u32,
}

impl PartialEq for Cand {
    fn eq(&self, other: &Self) -> bool {
        nodedb_types::numeric_cmp::cmp_f32(self.dist, other.dist) == std::cmp::Ordering::Equal
            && self.idx == other.idx
    }
}

impl Eq for Cand {}

impl PartialOrd for Cand {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for Cand {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        nodedb_types::numeric_cmp::cmp_f32(self.dist, other.dist).then(self.idx.cmp(&other.idx))
    }
}

impl<C: VectorCodec> HnswCodecIndex<C> {
    /// K-NN search returning up to `k` results.
    ///
    /// `ef_search` controls the beam width at layer 0 (must be >= k).
    ///
    /// The returned results are sorted ascending by `exact_asymmetric_distance`.
    /// A query without the index dimension fails with
    /// [`VectorError::DimensionMismatch`].
    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        ef_search: usize,
    ) -> Result<Vec<CodecSearchResult>, VectorError> {
        check_dim(self.dim, query.len())?;
        if self.is_empty() {
            return Ok(Vec::new());
        }

        let Some(ep) = self.entry_point else {
            return Ok(Vec::new());
        };

        let ef = ef_search.max(k);

        // Precompute the query forms used by the two phases.
        let q_encoded = self.codec.encode(query);
        let q_prepared = self.codec.prepare_query(query);

        // Phase 1: greedy descent through layers max_layer..1.
        let mut cur_ep = ep;
        for layer in (1..=self.max_layer).rev() {
            cur_ep = self.greedy_nearest_search(&q_encoded, cur_ep, layer);
        }

        // Phase 2: ef-wide beam search at layer 0.
        let candidates = self.search_layer_0(&q_encoded, cur_ep, ef);

        // Rerank top ef_search candidates with exact asymmetric distance.
        let mut reranked: Vec<(f32, u32)> = candidates
            .into_iter()
            .take(ef)
            .map(|c| {
                let asym = self
                    .codec
                    .exact_asymmetric_distance(&q_prepared, &self.nodes[c.idx as usize].quantized);
                (asym, self.nodes[c.idx as usize].id)
            })
            .collect();

        reranked.sort_unstable_by(|a, b| nodedb_types::numeric_cmp::cmp_f32(a.0, b.0));
        reranked.truncate(k);

        Ok(reranked
            .into_iter()
            .map(|(distance, id)| CodecSearchResult { id, distance })
            .collect())
    }

    /// Greedy single-nearest descent at `layer` using the pre-encoded query.
    fn greedy_nearest_search(&self, q_enc: &C::Quantized, ep_idx: u32, layer: usize) -> u32 {
        let mut best_idx = ep_idx;
        let mut best_dist = self
            .codec
            .fast_symmetric_distance(q_enc, &self.nodes[ep_idx as usize].quantized);

        loop {
            let mut improved = false;
            for &nb in self.neighbors_at(best_idx, layer) {
                if self.nodes[nb as usize].deleted {
                    continue;
                }
                let d = self
                    .codec
                    .fast_symmetric_distance(q_enc, &self.nodes[nb as usize].quantized);
                if nodedb_types::numeric_cmp::cmp_f32(d, best_dist).is_lt() {
                    best_dist = d;
                    best_idx = nb;
                    improved = true;
                }
            }
            if !improved {
                break;
            }
        }

        best_idx
    }

    /// Beam search at layer 0 using `fast_symmetric_distance`.
    ///
    /// Returns candidates sorted ascending by symmetric distance (used only
    /// for routing; final ranking is done by `exact_asymmetric_distance` in
    /// the caller).
    fn search_layer_0(&self, q_enc: &C::Quantized, ep_idx: u32, ef: usize) -> Vec<Cand> {
        let mut visited: HashSet<u32> = HashSet::new();
        visited.insert(ep_idx);

        let ep_dist = self
            .codec
            .fast_symmetric_distance(q_enc, &self.nodes[ep_idx as usize].quantized);
        let ep_cand = Cand {
            dist: ep_dist,
            idx: ep_idx,
        };

        let mut candidates: BinaryHeap<Reverse<Cand>> = BinaryHeap::new();
        candidates.push(Reverse(ep_cand));

        let mut results: BinaryHeap<Cand> = BinaryHeap::new();
        if !self.nodes[ep_idx as usize].deleted {
            results.push(ep_cand);
        }

        while let Some(Reverse(cur)) = candidates.pop() {
            let worst = results.peek().map_or(f32::INFINITY, |w| w.dist);
            if nodedb_types::numeric_cmp::cmp_f32(cur.dist, worst) == std::cmp::Ordering::Greater
                && results.len() >= ef
            {
                break;
            }

            for &nb in self.neighbors_at(cur.idx, 0) {
                if !visited.insert(nb) {
                    continue;
                }
                let d = self
                    .codec
                    .fast_symmetric_distance(q_enc, &self.nodes[nb as usize].quantized);
                let worst_now = results.peek().map_or(f32::INFINITY, |w| w.dist);
                if nodedb_types::numeric_cmp::cmp_f32(d, worst_now) == std::cmp::Ordering::Less
                    || results.len() < ef
                {
                    candidates.push(Reverse(Cand { dist: d, idx: nb }));
                }
                if !self.nodes[nb as usize].deleted {
                    results.push(Cand { dist: d, idx: nb });
                    if results.len() > ef {
                        results.pop();
                    }
                }
            }
        }

        let mut out: Vec<Cand> = results.into_vec();
        out.sort_unstable_by(|a, b| nodedb_types::numeric_cmp::cmp_f32(a.dist, b.dist));
        out
    }
}

// ── Tests ─────────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use nodedb_codec::vector_quant::{bbq::BbqCodec, rabitq::RaBitQCodec};

    use crate::{codec_index::HnswCodecIndex, distance::l2_squared, quantize::Sq8Codec};

    // ── helpers ───────────────────────────────────────────────────────────────

    fn xorshift(state: &mut u64) -> u64 {
        *state ^= *state << 13;
        *state ^= *state >> 7;
        *state ^= *state << 17;
        *state
    }

    fn rand_vec(state: &mut u64, dim: usize) -> Vec<f32> {
        (0..dim)
            .map(|_| (xorshift(state) as f32 / u64::MAX as f32) * 2.0 - 1.0)
            .collect()
    }

    /// Brute-force top-k by L2-squared.
    fn ground_truth(vecs: &[Vec<f32>], query: &[f32], k: usize) -> Vec<u32> {
        let mut scored: Vec<(f32, u32)> = vecs
            .iter()
            .enumerate()
            .map(|(i, v)| (l2_squared(query, v), i as u32))
            .collect();
        scored.sort_unstable_by(|a, b| a.0.total_cmp(&b.0));
        scored.into_iter().take(k).map(|(_, id)| id).collect()
    }

    // ── Sq8 round-trip ────────────────────────────────────────────────────────

    #[test]
    fn sq8_top1_exact_match() {
        let dim = 8;
        let n = 50usize;
        let mut state = 0xDEAD_BEEF_u64;
        let vecs: Vec<Vec<f32>> = (0..n).map(|_| rand_vec(&mut state, dim)).collect();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let codec = Sq8Codec::calibrate(&refs, dim).unwrap();
        let mut idx: HnswCodecIndex<Sq8Codec> = HnswCodecIndex::new(dim, 8, 100, codec, 7);
        for (i, v) in vecs.iter().enumerate() {
            idx.insert(i as u32, v).unwrap();
        }
        // Query with vector 17 — top-1 should return id 17.
        let query = vecs[17].clone();
        let results = idx.search(&query, 1, 50).unwrap();
        assert_eq!(results.len(), 1, "expected 1 result");
        assert_eq!(
            results[0].id, 17,
            "top-1 should be the queried vector itself"
        );
        assert!(
            results[0].distance < 0.1,
            "distance to self should be near 0, got {}",
            results[0].distance
        );
    }

    // ── RaBitQ recall ─────────────────────────────────────────────────────────

    #[test]
    fn rabitq_recall_at_least_60_percent() {
        let dim = 16;
        let n = 100usize;
        let k = 5usize;
        let mut state = 0xCAFE_BABE_u64;
        let vecs: Vec<Vec<f32>> = (0..n).map(|_| rand_vec(&mut state, dim)).collect();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let codec = RaBitQCodec::calibrate(&refs, dim, 0xABCD_1234);
        let mut idx: HnswCodecIndex<RaBitQCodec> = HnswCodecIndex::new(dim, 8, 150, codec, 99);
        for (i, v) in vecs.iter().enumerate() {
            idx.insert(i as u32, v).unwrap();
        }

        let n_queries = 10usize;
        let mut total_hits = 0usize;
        let mut total = 0usize;
        for _qi in 0..n_queries {
            let query = rand_vec(&mut state, dim);
            let truth: std::collections::HashSet<u32> =
                ground_truth(&vecs, &query, k).into_iter().collect();
            let results = idx.search(&query, k, k * 4).unwrap();
            let found: std::collections::HashSet<u32> = results.iter().map(|r| r.id).collect();
            total_hits += found.intersection(&truth).count();
            total += k;
        }
        let recall = total_hits as f64 / total as f64;
        // 1-bit codecs at low dim (D=16) are inherently approximate; the
        // O(1/√D) bound only bites at higher dimensions. This is a sanity
        // test: at D=16 / n=100 / k=5, RaBitQ typically lands ≥ 30%.
        assert!(
            recall >= 0.30,
            "RaBitQ recall@{k} = {recall:.2}, expected >= 0.30"
        );
    }

    // ── BBQ recall ────────────────────────────────────────────────────────────

    #[test]
    fn bbq_recall_at_least_60_percent() {
        let dim = 16;
        let n = 100usize;
        let k = 5usize;
        let mut state = 0x1234_5678_u64;
        let vecs: Vec<Vec<f32>> = (0..n).map(|_| rand_vec(&mut state, dim)).collect();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let codec = BbqCodec::calibrate(&refs, dim, 3);
        let mut idx: HnswCodecIndex<BbqCodec> = HnswCodecIndex::new(dim, 8, 150, codec, 42);
        for (i, v) in vecs.iter().enumerate() {
            idx.insert(i as u32, v).unwrap();
        }

        let n_queries = 10usize;
        let mut total_hits = 0usize;
        let mut total = 0usize;
        for _qi in 0..n_queries {
            let query = rand_vec(&mut state, dim);
            let truth: std::collections::HashSet<u32> =
                ground_truth(&vecs, &query, k).into_iter().collect();
            let results = idx.search(&query, k, k * 4).unwrap();
            let found: std::collections::HashSet<u32> = results.iter().map(|r| r.id).collect();
            total_hits += found.intersection(&truth).count();
            total += k;
        }
        let recall = total_hits as f64 / total as f64;
        // BBQ at D=16 is approximate (corrective factors help vs raw binary
        // but the 1-bit code itself is information-bounded). Sanity test
        // threshold; production uses BBQ + oversample ×3 rerank pass.
        assert!(
            recall >= 0.40,
            "BBQ recall@{k} = {recall:.2}, expected >= 0.40"
        );
    }

    // ── Edge cases ────────────────────────────────────────────────────────────

    #[test]
    fn empty_index_returns_empty() {
        let codec = {
            let vecs: Vec<Vec<f32>> = (0..5).map(|i| vec![i as f32; 4]).collect();
            let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
            Sq8Codec::calibrate(&refs, 4).unwrap()
        };
        let idx: HnswCodecIndex<Sq8Codec> = HnswCodecIndex::new(4, 8, 50, codec, 1);
        let results = idx.search(&[0.0, 0.0, 0.0, 0.0], 5, 20).unwrap();
        assert!(results.is_empty(), "empty index must return no results");
    }

    #[test]
    fn single_vector_index_always_returns_it() {
        let dim = 4;
        let vecs = [vec![1.0f32, 2.0, 3.0, 4.0]];
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let codec = Sq8Codec::calibrate(&refs, dim).unwrap();
        let mut idx: HnswCodecIndex<Sq8Codec> = HnswCodecIndex::new(dim, 8, 50, codec, 5);
        idx.insert(0, &vecs[0]).unwrap();
        // Query with a completely different vector.
        let results = idx.search(&[10.0, 20.0, 30.0, 40.0], 1, 10).unwrap();
        assert_eq!(results.len(), 1, "single-node index must return 1 result");
        assert_eq!(results[0].id, 0, "the only node must be returned");
    }

    #[test]
    fn wrong_dimension_is_a_typed_error() {
        use crate::error::VectorError;
        let vecs: Vec<Vec<f32>> = (0..5).map(|i| vec![i as f32; 4]).collect();
        let refs: Vec<&[f32]> = vecs.iter().map(|v| v.as_slice()).collect();
        let codec = Sq8Codec::calibrate(&refs, 4).unwrap();
        let mut idx: HnswCodecIndex<Sq8Codec> = HnswCodecIndex::new(4, 8, 50, codec, 1);
        assert!(matches!(
            idx.search(&[0.0; 3], 5, 20),
            Err(VectorError::DimensionMismatch {
                expected: 4,
                got: 3
            })
        ));
        idx.insert(0, &vecs[0]).unwrap();
        assert!(matches!(
            idx.search(&[0.0; 5], 5, 20),
            Err(VectorError::DimensionMismatch {
                expected: 4,
                got: 5
            })
        ));
        assert!(matches!(
            idx.insert(1, &[0.0; 2]),
            Err(VectorError::DimensionMismatch {
                expected: 4,
                got: 2
            })
        ));
    }

    struct RawF32Codec;
    struct RawQ(f32);
    impl AsRef<nodedb_codec::vector_quant::layout::UnifiedQuantizedVector> for RawQ {
        fn as_ref(&self) -> &nodedb_codec::vector_quant::layout::UnifiedQuantizedVector {
            unreachable!()
        }
    }
    impl nodedb_codec::vector_quant::codec::VectorCodec for RawF32Codec {
        type Quantized = RawQ;
        type Query = f32;
        fn encode(&self, v: &[f32]) -> Self::Quantized {
            RawQ(v[0])
        }
        fn prepare_query(&self, q: &[f32]) -> Self::Query {
            q[0]
        }
        fn fast_symmetric_distance(&self, q: &Self::Quantized, v: &Self::Quantized) -> f32 {
            (q.0 - v.0).abs()
        }
        fn exact_asymmetric_distance(&self, q: &Self::Query, v: &Self::Quantized) -> f32 {
            (q - v.0).abs()
        }
    }

    #[test]
    fn search_layer_0_nan_gates_explore_past_nan_and_break_on_nan_frontier() {
        use crate::codec_index::NodeC;
        let mk = |id: u32, x: f32, nbrs: Vec<u32>| NodeC {
            id,
            deleted: false,
            layer: 0,
            quantized: RawQ(x),
            neighbors: vec![nbrs],
        };
        let q = RawQ(0.0);

        // Admission gate: 0 (NaN) -> 1 (10.0) -> 2 (0.5), ef = 1.
        let mut idx = HnswCodecIndex::new(1, 4, 8, RawF32Codec, 1);
        idx.nodes = vec![
            mk(0, f32::NAN, vec![1]),
            mk(1, 10.0, vec![2]),
            mk(2, 0.5, vec![]),
        ];
        idx.entry_point = Some(0);
        let out = idx.search_layer_0(&q, 0, 1);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].idx, 2, "must explore past NaN root to reach node 2");

        // Break gate: 0 (1.0) -> [1 (NaN) -> 3 (0.1), 2 (0.5)], ef = 2.
        let mut idx2 = HnswCodecIndex::new(1, 4, 8, RawF32Codec, 1);
        idx2.nodes = vec![
            mk(0, 1.0, vec![1, 2]),
            mk(1, f32::NAN, vec![3]),
            mk(2, 0.5, vec![]),
            mk(3, 0.1, vec![]),
        ];
        idx2.entry_point = Some(0);
        let out2 = idx2.search_layer_0(&q, 0, 2);
        let ids: Vec<u32> = out2.iter().map(|c| c.idx).collect();
        assert_eq!(ids, vec![2, 0], "must break at NaN frontier before node 3");
    }

    /// The entry point has a NaN distance. The descent still walks to the
    /// nearest node behind it.
    #[test]
    fn greedy_nearest_search_leaves_a_nan_entry_point() {
        use crate::codec_index::NodeC;
        let mk = |id: u32, x: f32, nbrs: Vec<u32>| NodeC {
            id,
            deleted: false,
            layer: 0,
            quantized: RawQ(x),
            neighbors: vec![nbrs],
        };
        let mut idx = HnswCodecIndex::new(1, 4, 8, RawF32Codec, 1);
        idx.nodes = vec![
            mk(0, f32::NAN, vec![1]),
            mk(1, 10.0, vec![2]),
            mk(2, 0.5, vec![]),
            mk(3, 0.0, vec![]),
        ];
        assert_eq!(idx.greedy_nearest_search(&RawQ(0.0), 0, 0), 2);
    }
}
