use super::*;

fn timeline(anchors: &[(u64, u64)]) -> Timeline {
    Timeline::from_anchors(anchors.iter().map(|&(l, t)| LsnTimeAnchor::new(l, t)))
}

#[test]
fn a_target_resolves_to_the_last_anchor_at_or_before_it() {
    let t = timeline(&[(5, 100), (9, 200), (14, 300)]);
    assert_eq!(t.lsn_at_or_before(100), Ok(5));
    assert_eq!(t.lsn_at_or_before(250), Ok(9));
    assert_eq!(t.lsn_at_or_before(u64::MAX), Ok(14));
}

#[test]
fn a_target_before_the_first_anchor_is_a_typed_error() {
    let t = timeline(&[(5, 100), (9, 200)]);
    assert_eq!(
        t.lsn_at_or_before(99),
        Err(LsnTimeError::BeforeFirstAnchor {
            target_ns: 99,
            first_anchor_ns: 100
        })
    );
    assert_eq!(
        timeline(&[]).lsn_at_or_before(1),
        Err(LsnTimeError::NoAnchors)
    );
}

#[test]
fn an_anchor_that_does_not_advance_time_is_skipped() {
    let t = timeline(&[(5, 100), (9, 100), (14, 300)]);
    assert_eq!(t.lsn_at_or_before(200), Ok(5));
    assert_eq!(t.lsn_at_or_before(300), Ok(14));
}

#[test]
fn a_target_covers_its_whole_microsecond() {
    assert_eq!(target_ns(7), 7_999);
    let t = timeline(&[(5, 7_500), (9, 8_000)]);
    assert_eq!(t.lsn_at_or_before(target_ns(7)), Ok(5));
}
