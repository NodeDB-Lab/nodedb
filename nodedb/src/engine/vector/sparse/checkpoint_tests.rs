use nodedb_types::SparseVector;

use super::*;

fn make_sv(entries: &[(u32, f32)]) -> SparseVector {
    SparseVector::from_entries(entries.to_vec()).unwrap()
}

#[test]
fn history_survives_a_checkpoint() {
    let mut idx = SparseInvertedIndex::new();
    let old = idx.insert_at("doc1", &make_sv(&[(10, 0.5)]), 10);
    let new = idx.insert_at("doc1", &make_sv(&[(10, 0.9)]), 20);
    let gone = idx.insert_at("doc2", &make_sv(&[(30, 1.0)]), 12);
    idx.delete_at("doc2", 25);

    let bytes = idx.checkpoint_to_bytes().expect("encode");
    let back = SparseInvertedIndex::from_checkpoint(&bytes).expect("decode");

    assert_eq!(back.doc_count(), 1);
    assert_eq!(back.next_internal_id(), idx.next_internal_id());
    assert_eq!(back.doc_image("doc1"), idx.doc_image("doc1"));
    let h = back.history();
    assert!(h.ended_visible_at(old, 15));
    assert!(!h.live_visible_at(new, 19));
    assert!(h.ended_visible_at(gone, 24));
    assert!(!h.ended_visible_at(gone, 25));
    assert_eq!(h.ended_postings(30), &[(gone, 1.0)]);
}
