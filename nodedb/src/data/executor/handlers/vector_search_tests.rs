use nodedb_types::{Surrogate, SurrogateBitmap};

use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::hnsw::HnswParams;

use super::super::hybrid_key::HybridFusionKey;
use super::{surrogate_bitmap_to_global_ids, vector_leg_key};

/// Build a `VectorCollection` with `n` vectors of dimension 1.
/// Vector `i` is `[i as f32]` and is bound to `Surrogate(i as u32 + 1)`
/// (surrogates are 1-based to distinguish them from local IDs).
fn make_collection_with_surrogates(n: usize) -> VectorCollection {
    let mut coll = VectorCollection::new(1, HnswParams::default());
    for i in 0..n {
        let surrogate = Surrogate(i as u32 + 1);
        coll.insert_with_surrogate(vec![i as f32], surrogate)
            .unwrap();
    }
    coll
}

/// The first window holds `top_k` without a residual filter, and
/// `top_k × RESIDUAL_WINDOW_PER_HIT` floored at `MIN_RESIDUAL_WINDOW`
/// with one. Rerank oversample never widens it.
#[test]
fn fetch_window_ignores_oversample() {
    use super::super::vector_search_window::{
        MIN_RESIDUAL_WINDOW, RESIDUAL_WINDOW_PER_HIT, first_window,
    };
    assert_eq!(first_window(10, false), 10);
    assert_eq!(first_window(10, true), 10 * RESIDUAL_WINDOW_PER_HIT);
    assert_eq!(first_window(10, true), MIN_RESIDUAL_WINDOW);
    assert_eq!(first_window(3, true), MIN_RESIDUAL_WINDOW);
    assert_eq!(first_window(50, true), 100);
}

#[test]
fn surrogate_bitmap_translates_to_correct_global_ids() {
    let coll = make_collection_with_surrogates(10);

    // Allow only surrogates 1, 3, 5 (global vector IDs 0, 2, 4).
    let mut bm = SurrogateBitmap::new();
    bm.insert(Surrogate(1));
    bm.insert(Surrogate(3));
    bm.insert(Surrogate(5));

    let local_bm = surrogate_bitmap_to_global_ids(&coll, &bm);

    assert!(local_bm.contains(0), "Surrogate(1) → global_id 0");
    assert!(local_bm.contains(2), "Surrogate(3) → global_id 2");
    assert!(local_bm.contains(4), "Surrogate(5) → global_id 4");
    assert!(
        !local_bm.contains(1),
        "Surrogate(2) not in bitmap → global_id 1 absent"
    );
    assert!(
        !local_bm.contains(3),
        "Surrogate(4) not in bitmap → global_id 3 absent"
    );
    assert_eq!(local_bm.len(), 3);
}

#[test]
fn non_member_surrogates_never_appear_in_search_results() {
    // Insert 20 vectors, bind each to a unique surrogate.
    let coll = make_collection_with_surrogates(20);

    // Permit only even surrogates: Surrogate(2), Surrogate(4), ..., Surrogate(20).
    // Corresponding global IDs: 1, 3, ..., 19.
    let mut surrogate_bm = SurrogateBitmap::new();
    for i in (2u32..=20).step_by(2) {
        surrogate_bm.insert(Surrogate(i));
    }

    // Translate to local IDs and serialise for HNSW.
    let local_bm = surrogate_bitmap_to_global_ids(&coll, &surrogate_bm);
    let mut buf = Vec::new();
    local_bm.serialize_into(&mut buf).unwrap();

    // Search for nearest neighbours — all results must be even surrogates.
    let results = coll.search_with_bitmap_bytes(&[10.0], 5, 64, &buf).unwrap();

    assert!(!results.is_empty(), "expected at least one result");
    for r in &results {
        // `r.id` is the global vector ID; the bound surrogate is global_id + 1.
        let surrogate = Surrogate(r.id + 1);
        assert!(
            surrogate_bm.contains(surrogate),
            "result surrogate {:?} (global_id={}) is not in the filter bitmap",
            surrogate,
            r.id
        );
    }
}

/// The hybrid-fusion key derivation must yield `Headless` for a vector hit
/// with no surrogate binding and `Bound` for a bound hit. A headless row's
/// raw local id is never misread as a global surrogate, so it can never
/// fuse with a real FTS hit. This is the single shared helper both the
/// committed hybrid path and the transaction-overlay splice use.
#[test]
fn vector_leg_key_headless_emits_sentinel_bound_emits_surrogate() {
    // No collection at all → always headless.
    assert_eq!(vector_leg_key(None, 7), HybridFusionKey::Headless(7));

    let coll = make_collection_with_surrogates(3);
    // Local id 0 is bound to Surrogate(1): resolves to that surrogate's
    // storage key (never the sentinel).
    let bound = vector_leg_key(Some(&coll), 0);
    assert_eq!(
        bound,
        HybridFusionKey::for_surrogate(Surrogate(1)),
        "a bound hit must resolve to its surrogate's storage key"
    );
    assert_eq!(bound.to_string(), "00000001");
    // A local id with no surrogate binding in this collection → headless.
    assert_eq!(
        vector_leg_key(Some(&coll), 999),
        HybridFusionKey::Headless(999)
    );
}

#[test]
fn empty_surrogate_bitmap_returns_empty_results() {
    let coll = make_collection_with_surrogates(10);
    let empty_bm = SurrogateBitmap::new();

    let local_bm = surrogate_bitmap_to_global_ids(&coll, &empty_bm);
    let mut buf = Vec::new();
    local_bm.serialize_into(&mut buf).unwrap();

    let results = coll.search_with_bitmap_bytes(&[5.0], 5, 64, &buf).unwrap();
    assert!(results.is_empty(), "empty bitmap should yield no results");
}
