use super::*;

/// An id that ends twice keeps only its newest postings. Older dimensions
/// never score under the new span, and a purge leaves nothing behind.
#[test]
fn ending_an_id_again_replaces_its_postings_and_its_bytes() {
    let mut h = SparseHistory::default();
    h.end(1, "d".into(), &[(5, 0.5)], 10, 20);
    h.end(1, "d".into(), &[(6, 0.7), (7, 0.9)], 20, 30);
    assert!(h.ended_postings(5).is_empty());
    assert_eq!(h.ended_postings(6), &[(1, 0.7)]);
    assert_eq!(h.ended_count(), 1);

    h.purge_below(30);
    assert!(h.ended_postings(6).is_empty());
    assert_eq!(h.resident_bytes(), 0);
}

#[test]
fn an_ended_version_is_visible_over_its_span_only() {
    let mut h = SparseHistory::default();
    h.end(1, "d".into(), &[(5, 0.5)], 10, 20);
    assert!(!h.ended_visible_at(1, 9));
    assert!(h.ended_visible_at(1, 10));
    assert!(h.ended_visible_at(1, 19));
    assert!(!h.ended_visible_at(1, 20));
    assert_eq!(h.ended_postings(5), &[(1, 0.5)]);
}

#[test]
fn an_empty_span_is_not_kept() {
    let mut h = SparseHistory::default();
    h.end(1, "d".into(), &[(5, 0.5)], 20, 20);
    assert_eq!(h.ended_count(), 0);
    assert!(h.ended_postings(5).is_empty());
}

#[test]
fn a_live_start_hides_the_version_below_it() {
    let mut h = SparseHistory::default();
    h.record_live(3, 15);
    assert!(!h.live_visible_at(3, 14));
    assert!(h.live_visible_at(3, 15));
    assert!(
        h.live_visible_at(4, i64::MIN),
        "no start: visible everywhere"
    );
}

#[test]
fn purge_keeps_the_version_visible_at_the_horizon() {
    let mut h = SparseHistory::default();
    h.end(1, "d".into(), &[(5, 0.5)], 10, 20);
    h.end(2, "d".into(), &[(5, 0.6)], 20, 30);
    h.record_live(3, 30);
    assert_eq!(h.purge_below(25), 1);
    assert!(!h.ended_visible_at(1, 15), "successor started at 20 <= 25");
    assert!(h.ended_visible_at(2, 25), "visible at the horizon");
    assert_eq!(h.live_from(3), 30, "starts above the horizon");
    assert_eq!(h.purge_below(30), 1);
    assert_eq!(h.live_from(3), i64::MIN, "every retained cut reads it");
    assert!(h.is_empty());
}
