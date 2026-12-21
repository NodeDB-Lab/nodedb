use super::*;

fn make_sv(entries: &[(u32, f32)]) -> SparseVector {
    SparseVector::from_entries(entries.to_vec()).unwrap()
}

#[test]
fn insert_and_lookup() {
    let mut idx = SparseInvertedIndex::new();
    let sv = make_sv(&[(10, 0.5), (20, 0.8)]);
    idx.insert("doc1", &sv);

    assert_eq!(idx.doc_count(), 1);
    assert_eq!(idx.dim_count(), 2);

    let postings = idx.get_postings(10).unwrap();
    assert_eq!(postings.len(), 1);
    assert_eq!(postings[0].1, 0.5);
}

#[test]
fn upsert_replaces() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5)]));
    idx.insert("doc1", &make_sv(&[(20, 0.9)]));

    assert_eq!(idx.doc_count(), 1);
    // Dim 10 should be gone, dim 20 should be present.
    assert!(idx.get_postings(10).is_none());
    assert_eq!(idx.get_postings(20).unwrap().len(), 1);
}

#[test]
fn delete() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5), (20, 0.8)]));
    assert!(idx.delete("doc1"));
    assert_eq!(idx.doc_count(), 0);
    assert!(idx.get_postings(10).is_none());
    assert!(idx.get_postings(20).is_none());
    assert!(!idx.delete("doc1")); // already gone
}

#[test]
fn checkpoint_roundtrip() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5), (20, 0.8)]));
    idx.insert("doc2", &make_sv(&[(20, 0.3), (30, 1.0)]));

    let bytes = idx.checkpoint_to_bytes().expect("encode");
    let restored = SparseInvertedIndex::from_checkpoint(&bytes).unwrap();

    assert_eq!(restored.doc_count(), 2);
    assert_eq!(restored.dim_count(), 3);
    assert!(restored.resolve_doc_id(0).is_some());
}

#[test]
fn multiple_docs_same_dim() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(5, 0.3)]));
    idx.insert("doc2", &make_sv(&[(5, 0.7)]));
    idx.insert("doc3", &make_sv(&[(5, 0.1)]));

    let postings = idx.get_postings(5).unwrap();
    assert_eq!(postings.len(), 3);
}

#[test]
fn a_rolled_back_upsert_restores_the_prior_entries_and_id_counter() {
    let mut idx = SparseInvertedIndex::new();
    idx.insert("doc1", &make_sv(&[(10, 0.5), (20, 0.8)]));
    idx.insert("doc2", &make_sv(&[(10, 0.1)]));
    let prior = idx.doc_image("doc1");
    let next_id = idx.next_internal_id();

    idx.insert("doc1", &make_sv(&[(30, 0.9)]));
    idx.roll_back_doc("doc1", prior.as_ref(), next_id);

    assert_eq!(idx.doc_image("doc1"), prior);
    assert_eq!(idx.next_internal_id(), next_id);
    assert!(idx.get_postings(30).is_none());
    assert_eq!(
        idx.get_postings(10).map(<[(u32, f32)]>::to_vec),
        Some(vec![(0, 0.5), (1, 0.1)]),
        "the restored posting keeps its id order"
    );
}

#[test]
fn an_overwrite_keeps_the_prior_version_ended_at_its_ordinal() {
    let mut idx = SparseInvertedIndex::new();
    let first = idx.insert_at("doc1", &make_sv(&[(10, 0.5)]), 10);
    let second = idx.insert_at("doc1", &make_sv(&[(20, 0.9)]), 20);
    assert_eq!(idx.doc_count(), 1);
    assert!(
        idx.get_postings(10).is_none(),
        "live postings hold the new version"
    );
    let h = idx.history();
    assert!(h.ended_visible_at(first, 15));
    assert!(!h.ended_visible_at(first, 20));
    assert!(!h.live_visible_at(second, 19));
    assert!(h.live_visible_at(second, 20));
    assert_eq!(
        idx.resolve_doc_id(first),
        Some("doc1"),
        "an ended id resolves"
    );
}

#[test]
fn a_delete_ends_the_live_version() {
    let mut idx = SparseInvertedIndex::new();
    let id = idx.insert_at("doc1", &make_sv(&[(10, 0.5)]), 10);
    assert!(idx.delete_at("doc1", 30));
    assert!(idx.is_empty());
    assert!(idx.history().ended_visible_at(id, 29));
    assert!(!idx.history().ended_visible_at(id, 30));
    assert!(!idx.delete_at("doc1", 40), "no live version left");
}

#[test]
fn a_rolled_back_overwrite_revives_the_ended_version() {
    let mut idx = SparseInvertedIndex::new();
    let first = idx.insert_at("doc1", &make_sv(&[(10, 0.5)]), 10);
    let prior = idx.doc_image("doc1");
    let next_id = idx.next_internal_id();
    idx.insert_at("doc1", &make_sv(&[(20, 0.9)]), 20);
    idx.roll_back_doc("doc1", prior.as_ref(), next_id);
    assert_eq!(idx.doc_image("doc1"), prior);
    assert_eq!(
        idx.history().ended_count(),
        0,
        "the revived version left the history"
    );
    assert!(
        !idx.history().live_visible_at(first, 9),
        "it keeps its own start"
    );
    assert!(idx.get_postings(20).is_none());
}

#[test]
fn purge_drops_versions_superseded_at_or_below_the_horizon() {
    let mut idx = SparseInvertedIndex::new();
    let v1 = idx.insert_at("doc1", &make_sv(&[(10, 0.5)]), 10);
    let v2 = idx.insert_at("doc1", &make_sv(&[(10, 0.6)]), 20);
    idx.insert_at("doc1", &make_sv(&[(10, 0.7)]), 30);
    assert_eq!(idx.purge_sparse_versions_below(25), 1);
    assert!(
        idx.resolve_doc_id(v1).is_none(),
        "successor started at 20 <= 25"
    );
    assert!(
        idx.history().ended_visible_at(v2, 25),
        "the version visible at the horizon stays"
    );
}

#[test]
fn a_rolled_back_insert_of_a_new_document_removes_it() {
    let mut idx = SparseInvertedIndex::new();
    let next_id = idx.next_internal_id();
    idx.insert("doc1", &make_sv(&[(10, 0.5)]));
    idx.roll_back_doc("doc1", None, next_id);
    assert!(idx.doc_image("doc1").is_none());
    assert_eq!(idx.doc_count(), 0);
    assert!(idx.get_postings(10).is_none());
}

/// The byte count follows every insert, end, revive, and purge exactly.
#[test]
fn resident_bytes_follow_every_write() {
    let mut idx = SparseInvertedIndex::new();
    assert_eq!(idx.resident_bytes(), 0);
    let one = live_doc_bytes("d1".len(), 2);
    idx.insert_at("d1", &make_sv(&[(1, 0.5), (2, 0.25)]), 10);
    assert_eq!(idx.resident_bytes(), one + 12, "the live doc and its start");

    let prior = idx.doc_image("d1");
    let next_id = idx.next_internal_id();
    idx.insert_at("d1", &make_sv(&[(3, 1.0)]), 20);
    let ended = idx.history().resident_bytes() - 12;
    assert!(ended > 0, "the ended version is history");
    assert_eq!(
        idx.resident_bytes(),
        live_doc_bytes("d1".len(), 1) + 12 + ended
    );

    idx.roll_back_doc("d1", prior.as_ref(), next_id);
    assert_eq!(
        idx.resident_bytes(),
        one + 12,
        "a revive restores the bytes"
    );

    idx.insert_at("d1", &make_sv(&[(3, 1.0)]), 20);
    assert_eq!(idx.purge_sparse_versions_below(30), 1);
    assert_eq!(
        idx.resident_bytes(),
        live_doc_bytes("d1".len(), 1),
        "the purge releases the ended version and the settled start"
    );
    assert!(idx.delete("d1"));
    assert_eq!(idx.resident_bytes(), 0);
}
