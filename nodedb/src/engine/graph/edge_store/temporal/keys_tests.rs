use super::*;

#[test]
fn version_key_zero_padded_20_digits() {
    let k = versioned_edge_key("c", "a", "L", "b", 42).unwrap();
    assert!(k.ends_with("\x0000000000000000000042"));
    assert_eq!(
        k.len(),
        "c\x00a\x00L\x00b\x00\x00".len() + SYSTEM_TIME_WIDTH
    );
}

#[test]
fn version_key_sorts_chronologically() {
    let a = versioned_edge_key("c", "a", "L", "b", 100).unwrap();
    let b = versioned_edge_key("c", "a", "L", "b", 2_000).unwrap();
    let c = versioned_edge_key("c", "a", "L", "b", 30_000_000).unwrap();
    assert!(a < b);
    assert!(b < c);
}

#[test]
fn negative_system_time_rejected() {
    assert!(versioned_edge_key("c", "a", "L", "b", -1).is_err());
}

#[test]
fn nul_edge_id_rejected() {
    assert!(versioned_edge_key_with_id("c", "a", "L", "b", "bad\0id", 1).is_err());
}

#[test]
fn parse_versioned_roundtrip() {
    let k = versioned_edge_key("coll", "alice", "KNOWS", "bob", 1_700_000_000_000).unwrap();
    let (c, s, l, d, e, t) = parse_versioned_edge_key(&k).unwrap();
    assert_eq!(
        (c, s, l, d, e, t),
        ("coll", "alice", "KNOWS", "bob", "", 1_700_000_000_000)
    );
    assert!(!is_legacy_versioned_edge_key(&k));

    let k2 = versioned_edge_key_with_id(
        "coll",
        "alice",
        "BUYS",
        "bob",
        "purchase-001",
        1_700_000_000_000,
    )
    .unwrap();
    let (c, s, l, d, e, t) = parse_versioned_edge_key(&k2).unwrap();
    assert_eq!(
        (c, s, l, d, e, t),
        (
            "coll",
            "alice",
            "BUYS",
            "bob",
            "purchase-001",
            1_700_000_000_000
        )
    );

    let legacy = "coll\x00alice\x00KNOWS\x00bob\x0000000001700000000000";
    let (c, s, l, d, e, t) = parse_versioned_edge_key(legacy).unwrap();
    assert_eq!(
        (c, s, l, d, e, t),
        ("coll", "alice", "KNOWS", "bob", "", 1_700_000_000_000)
    );
    assert!(is_legacy_versioned_edge_key(legacy));
}

#[test]
fn parallel_edge_id_prefixes_do_not_collide() {
    let p_empty = edge_version_prefix_with_id("c", "a", "L", "b", "");
    let u_empty = versioned_edge_key_with_id("c", "a", "L", "b", "", i64::MAX).unwrap();
    for eid in ["-", "0", "00000000000000000000", "1", "p1", "p10"] {
        let k = versioned_edge_key_with_id("c", "a", "L", "b", eid, 42).unwrap();
        assert!(
            !(k >= p_empty && k <= u_empty),
            "{eid} collided with '' range"
        );
    }
    let p_p1 = edge_version_prefix_with_id("c", "a", "L", "b", "p1");
    let u_p1 = versioned_edge_key_with_id("c", "a", "L", "b", "p1", i64::MAX).unwrap();
    let k_p10 = versioned_edge_key_with_id("c", "a", "L", "b", "p10", 42).unwrap();
    assert!(!(k_p10 >= p_p1 && k_p10 <= u_p1));
}

#[test]
fn parse_rejects_wrong_width() {
    let bad = "c\x00a\x00L\x00b\x0042";
    assert!(parse_versioned_edge_key(bad).is_none());
    let bad6 = "c\x00a\x00L\x00b\x00e1\x00+0000000000000000042";
    assert!(parse_versioned_edge_key(bad6).is_none());
}

#[test]
fn sentinel_distinctness() {
    assert!(is_tombstone(TOMBSTONE_SENTINEL));
    assert!(!is_tombstone(GDPR_ERASURE_SENTINEL));
    assert!(is_gdpr_erasure(GDPR_ERASURE_SENTINEL));
    assert!(!is_gdpr_erasure(TOMBSTONE_SENTINEL));
    assert!(is_sentinel(TOMBSTONE_SENTINEL));
    assert!(is_sentinel(GDPR_ERASURE_SENTINEL));
    assert!(!is_sentinel(&[0x93]));
    assert!(!is_sentinel(&[0x83]));
}

#[test]
fn edge_ref_reversed_swaps_src_dst() {
    let e = EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), "c", "a", "L", "b");
    let r = e.reversed();
    assert_eq!(r.src, "b");
    assert_eq!(r.dst, "a");
    assert_eq!(r.collection, "c");
    assert_eq!(r.label, "L");
}

/// The reverse index writes the same edge from the other endpoint, so the
/// identities must swap with the names. Carrying them straight through
/// would bind each node to the other's surrogate.
#[test]
fn edge_ref_reversed_swaps_surrogates_with_endpoints() {
    let e = EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), "c", "a", "L", "b")
        .with_surrogates(Surrogate::new(10), Surrogate::new(20));
    let r = e.reversed();
    assert_eq!(r.src, "b");
    assert_eq!(r.src_surrogate, Some(Surrogate::new(20)));
    assert_eq!(r.dst, "a");
    assert_eq!(r.dst_surrogate, Some(Surrogate::new(10)));
}

#[test]
fn edge_ref_without_surrogates_records_no_binding() {
    let e = EdgeRef::new(DatabaseId::DEFAULT, TenantId::new(1), "c", "a", "L", "b");
    assert_eq!(e.src_surrogate, None);
    assert_eq!(e.dst_surrogate, None);
}
