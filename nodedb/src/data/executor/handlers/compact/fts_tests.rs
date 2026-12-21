use super::*;

#[test]
fn segment_ids_are_unique_within_process() {
    let mut seen = std::collections::HashSet::new();
    for _ in 0..10_000 {
        assert!(
            seen.insert(fts_new_segment_id()),
            "fts_new_segment_id produced a duplicate within a single process run"
        );
    }
}
