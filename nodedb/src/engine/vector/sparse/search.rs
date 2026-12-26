// SPDX-License-Identifier: BUSL-1.1

//! Sparse vector dot-product search with top-K selection.
//!
//! Iterates query dimensions, looks up each in the inverted index's posting
//! lists, and accumulates per-document scores. Returns the top-K documents
//! by descending score via a bounded min-heap.

use std::collections::{BinaryHeap, HashMap};

use nodedb_types::SparseVector;

use super::index::SparseInvertedIndex;

/// A scored result from sparse vector search.
#[derive(Debug, Clone)]
pub struct SparseSearchResult {
    /// Internal document ID in the sparse index.
    pub internal_id: u32,
    /// Dot-product score: Σ q[d] * doc[d] for shared dimensions.
    pub score: f32,
    /// Resolved string document ID (if available).
    pub doc_id: Option<String>,
}

/// Search the sparse inverted index for documents most similar to the query.
///
/// Computes dot-product scores by iterating query dimensions and accumulating
/// weights from the live posting lists. Returns top-K results sorted by
/// score descending.
///
/// Complexity: O(Σ postings_length for query dimensions + K log K).
pub fn dot_product_topk(
    index: &SparseInvertedIndex,
    query: &SparseVector,
    top_k: usize,
) -> Vec<SparseSearchResult> {
    if query.is_empty() || index.is_empty() || top_k == 0 {
        return Vec::new();
    }
    let mut scores: HashMap<u32, f32> = HashMap::new();
    for &(dim, q_weight) in query.entries() {
        if let Some(postings) = index.get_postings(dim) {
            for &(doc_id, doc_weight) in postings {
                *scores.entry(doc_id).or_insert(0.0) += q_weight * doc_weight;
            }
        }
    }
    top_k_of(index, &scores, top_k)
}

/// [`dot_product_topk`] over the versions visible at system-time ordinal
/// `at`: the live versions started at or below `at`, and the ended versions
/// whose span holds `at`.
pub fn dot_product_topk_at(
    index: &SparseInvertedIndex,
    query: &SparseVector,
    top_k: usize,
    at: i64,
) -> Vec<SparseSearchResult> {
    if query.is_empty() || top_k == 0 {
        return Vec::new();
    }
    let history = index.history();
    let mut scores: HashMap<u32, f32> = HashMap::new();
    for &(dim, q_weight) in query.entries() {
        if let Some(postings) = index.get_postings(dim) {
            for &(id, doc_weight) in postings {
                if history.live_visible_at(id, at) {
                    *scores.entry(id).or_insert(0.0) += q_weight * doc_weight;
                }
            }
        }
        for &(id, doc_weight) in history.ended_postings(dim) {
            if history.ended_visible_at(id, at) {
                *scores.entry(id).or_insert(0.0) += q_weight * doc_weight;
            }
        }
    }
    top_k_of(index, &scores, top_k)
}

/// The `top_k` highest of `scores`, best first, with each id resolved.
fn top_k_of(
    index: &SparseInvertedIndex,
    scores: &HashMap<u32, f32>,
    top_k: usize,
) -> Vec<SparseSearchResult> {
    if top_k == 0 || scores.is_empty() {
        return Vec::new();
    }

    // Top-K selection via min-heap bounded to K entries.
    let mut heap: BinaryHeap<std::cmp::Reverse<HeapEntry>> =
        BinaryHeap::with_capacity(top_k.min(scores.len()).saturating_add(1));

    for (doc_id, score) in scores {
        heap.push(std::cmp::Reverse(HeapEntry {
            score: *score,
            doc_id: *doc_id,
        }));
        if heap.len() > top_k {
            heap.pop(); // Remove smallest.
        }
    }

    // `into_sorted_vec` on `BinaryHeap<Reverse<T>>` returns ascending `Reverse`
    // order, which is descending actual score order.
    heap.into_sorted_vec()
        .into_iter()
        .map(|std::cmp::Reverse(entry)| SparseSearchResult {
            internal_id: entry.doc_id,
            score: entry.score,
            doc_id: index.resolve_doc_id(entry.doc_id).map(String::from),
        })
        .collect()
}

/// Min-heap entry: ordered by score ascending so the heap root is the minimum.
#[derive(Debug)]
struct HeapEntry {
    score: f32,
    doc_id: u32,
}

impl PartialEq for HeapEntry {
    fn eq(&self, other: &Self) -> bool {
        nodedb_types::numeric_cmp::cmp_f32_desc(other.score, self.score)
            == std::cmp::Ordering::Equal
            && self.doc_id == other.doc_id
    }
}

impl Eq for HeapEntry {}

impl PartialOrd for HeapEntry {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HeapEntry {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        // Ascending by score with NaN ordered smallest so a min-heap
        // (`BinaryHeap<Reverse<HeapEntry>>`) evicts NaN before any finite score.
        nodedb_types::numeric_cmp::cmp_f32_desc(other.score, self.score)
            .then(self.doc_id.cmp(&other.doc_id))
    }
}

#[cfg(test)]
#[path = "search_tests.rs"]
mod tests;
