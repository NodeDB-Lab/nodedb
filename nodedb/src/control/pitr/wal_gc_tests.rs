use super::*;

#[test]
fn only_segments_wholly_below_the_floor_are_collectable() {
    let segments = [1, 100, 200, 300, 400];
    // 250 lies in the segment starting at 200: it and all above stay.
    assert_eq!(collectable_segments(&segments, Lsn::new(250)), [1, 100]);
    // A floor on a segment's first LSN keeps that segment.
    assert_eq!(collectable_segments(&segments, Lsn::new(200)), [1, 100]);
    assert_eq!(collectable_segments(&segments, Lsn::new(199)), [1]);
}

#[test]
fn the_newest_segment_is_never_collectable() {
    assert!(collectable_segments(&[5], Lsn::new(u64::MAX)).is_empty());
    assert_eq!(collectable_segments(&[5, 9], Lsn::new(u64::MAX)), [5]);
    assert!(collectable_segments(&[], Lsn::new(10)).is_empty());
}

#[test]
fn a_floor_below_the_archive_collects_nothing() {
    assert!(collectable_segments(&[100, 200], Lsn::new(50)).is_empty());
}
