use super::*;

fn seg<'a>(scope: &'a CollectionScope, id: &'a str) -> FtsSegmentRef<'a> {
    FtsSegmentRef {
        scope,
        field: None,
        segment_id: id,
    }
}

#[test]
fn empty_bytes_first_strike_returns_segment_error() {
    let reg = Arc::new(QuarantineRegistry::new());
    let scope = CollectionScope::new(1, 1, "coll");
    // Empty bytes → Truncated (CRC-class). First strike returns SegmentError.
    let r1 = validate_fts_segment_bytes(&reg, vec![], &seg(&scope, "seg1"));
    assert!(matches!(r1, Err(FtsOrQuarantine::Segment(_))));
}

#[test]
fn empty_bytes_second_strike_returns_quarantined() {
    let reg = Arc::new(QuarantineRegistry::new());
    let scope = CollectionScope::new(1, 1, "coll");
    let _ = validate_fts_segment_bytes(&reg, vec![], &seg(&scope, "seg2"));
    let r2 = validate_fts_segment_bytes(&reg, vec![], &seg(&scope, "seg2"));
    assert!(matches!(r2, Err(FtsOrQuarantine::Quarantined(_))));
}

#[test]
fn success_clears_strike() {
    let reg = Arc::new(QuarantineRegistry::new());
    let scope = CollectionScope::new(1, 1, "coll");
    let s = seg(&scope, "seg3");
    let _ = validate_fts_segment_bytes(&reg, vec![], &s);
    reg.record_success(&s.key());
    // The strike is cleared, so the next failure is a first strike again.
    let r = validate_fts_segment_bytes(&reg, vec![], &s);
    assert!(matches!(r, Err(FtsOrQuarantine::Segment(_))));
}

#[test]
fn two_fields_of_one_collection_are_separate() {
    let reg = Arc::new(QuarantineRegistry::new());
    let scope = CollectionScope::new(1, 1, "coll");
    let title = FtsSegmentRef {
        scope: &scope,
        field: Some("title"),
        segment_id: "s1",
    };
    let body = FtsSegmentRef {
        scope: &scope,
        field: Some("body"),
        segment_id: "s1",
    };
    let _ = validate_fts_segment_bytes(&reg, vec![], &title);
    let _ = validate_fts_segment_bytes(&reg, vec![], &title);
    assert!(reg.is_quarantined(&title.key()));
    assert!(!reg.is_quarantined(&body.key()));
}
