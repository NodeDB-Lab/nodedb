use super::*;

fn version(sys_from: i64, sys_to: i64, value: &[u8]) -> HistoryVersion {
    HistoryVersion {
        sys_from,
        sys_to,
        value: value.to_vec(),
        expire_at_ms: 0,
        surrogate: Surrogate::new(1),
    }
}

#[test]
fn a_read_sees_the_version_whose_interval_holds_it() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 20, b"a"));
    h.record(b"k", version(20, 30, b"b"));
    assert!(h.visible_at(b"k", 9).is_none());
    assert_eq!(
        h.visible_at(b"k", 10).map(|v| v.value.as_slice()),
        Some(&b"a"[..])
    );
    assert_eq!(
        h.visible_at(b"k", 19).map(|v| v.value.as_slice()),
        Some(&b"a"[..])
    );
    assert_eq!(
        h.visible_at(b"k", 20).map(|v| v.value.as_slice()),
        Some(&b"b"[..])
    );
    assert!(h.visible_at(b"k", 30).is_none());
}

#[test]
fn a_gap_after_a_delete_reads_as_absent() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 20, b"a"));
    h.record(b"k", version(40, 50, b"b"));
    assert!(h.visible_at(b"k", 25).is_none());
    assert_eq!(
        h.visible_at(b"k", 45).map(|v| v.value.as_slice()),
        Some(&b"b"[..])
    );
}

#[test]
fn a_zero_width_version_is_not_stored() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 10, b"a"));
    assert!(h.is_empty());
    assert_eq!(h.bytes(), 0);
}

#[test]
fn purge_keeps_the_version_visible_at_the_horizon() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 20, b"a"));
    h.record(b"k", version(20, 30, b"b"));
    h.record(b"gone", version(5, 15, b"x"));
    assert_eq!(h.purge_below(25), 2);
    assert_eq!(
        h.visible_at(b"k", 25).map(|v| v.value.as_slice()),
        Some(&b"b"[..])
    );
    assert!(
        h.versions_of(b"gone").is_empty(),
        "a key deleted below the horizon leaves"
    );
    assert_eq!(h.version_count(), 1);
}

#[test]
fn purge_at_the_end_ordinal_removes_the_version() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 20, b"a"));
    assert_eq!(h.purge_below(19), 0);
    assert_eq!(h.purge_below(20), 1);
    assert!(h.is_empty());
    assert_eq!(h.bytes(), 0);
}

#[test]
fn replace_makes_the_list_the_whole_history() {
    let mut h = KvHistory::default();
    let v = |from: i64, to: i64| HistoryVersion {
        sys_from: from,
        sys_to: to,
        value: vec![1],
        expire_at_ms: 0,
        surrogate: Surrogate::new(1),
    };
    h.record(b"k", v(1, 2));
    h.record(b"k", v(2, 3));
    h.replace(b"k", vec![v(5, 6)]);
    assert_eq!(h.versions_of(b"k"), &[v(5, 6)]);
    assert_eq!(h.version_count(), 1);
    h.replace(b"k", Vec::new());
    assert!(h.is_empty());
    assert_eq!(h.bytes(), 0);
}

#[test]
fn splice_ends_the_version_before_and_replaces_its_own() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 50, b"a"));
    h.splice(b"k", version(20, 50, b"b"));
    assert_eq!(
        h.versions_of(b"k")
            .iter()
            .map(|v| (v.sys_from, v.sys_to))
            .collect::<Vec<_>>(),
        vec![(10, 20), (20, 50)]
    );
    h.splice(b"k", version(20, 50, b"b"));
    assert_eq!(
        h.version_count(),
        2,
        "a splice at the same ordinal replaces"
    );
    assert_eq!(
        h.visible_at(b"k", 15).map(|v| v.value.as_slice()),
        Some(&b"a"[..])
    );
    assert_eq!(
        h.visible_at(b"k", 25).map(|v| v.value.as_slice()),
        Some(&b"b"[..])
    );
}

#[test]
fn remove_version_takes_out_one_version_and_its_bytes() {
    let mut h = KvHistory::default();
    h.record(b"k", version(10, 20, b"a"));
    let one = h.bytes();
    h.record(b"k", version(20, 30, b"b"));
    assert!(h.remove_version(b"k", 20));
    assert_eq!(h.bytes(), one);
    assert_eq!(h.version_count(), 1);
    assert!(!h.remove_version(b"k", 15), "no version starts there");
    assert!(h.remove_version(b"k", 10));
    assert!(h.is_empty());
    assert_eq!(h.bytes(), 0, "the key leaves with its last version");
}
