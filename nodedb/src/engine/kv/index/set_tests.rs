use super::*;

const COMPLETE: IndexCoverage = IndexCoverage::Complete;

/// A complete index answers a miss with no candidates; a partial one
/// answers nothing, so the caller reads every row.
#[test]
fn only_a_complete_index_answers_an_equality() {
    let mut set = KvIndexSet::new();
    set.add_index("region", 0, COMPLETE);
    set.add_index("status", 1, IndexCoverage::SinceRegistration);
    set.on_put(b"k1", &[("region", b"us"), ("status", b"on")], None);

    assert_eq!(
        set.complete_eq_candidates("region", b"us"),
        Some(vec![b"k1".as_slice()])
    );
    assert_eq!(
        set.complete_eq_candidates("region", b"eu"),
        Some(Vec::new())
    );
    assert_eq!(set.complete_eq_candidates("status", b"on"), None);
    assert_eq!(set.complete_eq_candidates("name", b"x"), None);
}

/// A partial field index gives way to a complete composite leading with
/// the field; a partial composite answers nothing.
#[test]
fn a_complete_composite_answers_for_its_leading_field() {
    let mut set = KvIndexSet::new();
    set.add_index("region", 0, IndexCoverage::SinceRegistration);
    set.add_composite_index(vec!["region".into(), "status".into()], vec![0, 1], COMPLETE);
    set.add_composite_index(
        vec!["status".into(), "region".into()],
        vec![1, 0],
        IndexCoverage::SinceRegistration,
    );
    set.on_put(b"k1", &[("region", b"us"), ("status", b"on")], None);

    assert_eq!(
        set.complete_eq_candidates("region", b"us"),
        Some(vec![b"k1".as_slice()])
    );
    assert_eq!(set.complete_eq_candidates("status", b"on"), None);
}

#[test]
fn composite_eq_candidates_do_not_match_longer_prefix_values() {
    let mut set = KvIndexSet::new();
    set.add_composite_index(vec!["region".into(), "status".into()], vec![0, 1], COMPLETE);
    set.on_put(b"k1", &[("region", b"us"), ("status", b"on")], None);
    set.on_put(b"k2", &[("region", b"us-east"), ("status", b"on")], None);

    assert_eq!(
        set.complete_eq_candidates("region", b"us"),
        Some(vec![b"k1".as_slice()])
    );
}

#[test]
fn index_set_zero_index_fast_path() {
    let set = KvIndexSet::new();
    assert!(set.is_empty());
    assert_eq!(set.index_count(), 0);
}

#[test]
fn index_set_add_and_remove() {
    let mut set = KvIndexSet::new();
    assert!(set.add_index("region", 2, COMPLETE));
    assert!(!set.add_index("region", 2, COMPLETE)); // Duplicate.
    assert_eq!(set.index_count(), 1);
    assert!(!set.is_empty());

    assert!(set.remove_index("region").is_some());
    assert!(set.is_empty());
    assert!(set.remove_index("region").is_none());
}

#[test]
fn index_set_on_put_maintains_indexes() {
    let mut set = KvIndexSet::new();
    set.add_index("region", 2, COMPLETE);
    set.add_index("status", 3, COMPLETE);

    let field_values: Vec<(&str, &[u8])> = vec![("region", b"us-east"), ("status", b"active")];

    let writes = set.on_put(b"key1", &field_values, None);
    assert_eq!(writes, 2); // One per index.

    assert_eq!(set.lookup_eq("region", b"us-east").len(), 1);
    assert_eq!(set.lookup_eq("status", b"active").len(), 1);
}

#[test]
fn identical_update_elides_index_writes() {
    // An in-place update that leaves the indexed value unchanged must not
    // rewrite the index when the pair is already present.
    let mut set = KvIndexSet::new();
    set.add_index("status", 0, COMPLETE);
    set.on_put(b"k1", &[("status", b"active")], None);
    let writes = set.on_put(
        b"k1",
        &[("status", b"active")],
        Some(&[("status", b"active")]),
    );
    assert_eq!(
        writes, 0,
        "identical update must elide index writes (got {writes})"
    );
}

#[test]
fn index_set_on_put_update_replaces_old() {
    let mut set = KvIndexSet::new();
    set.add_index("status", 0, COMPLETE);

    // Insert.
    set.on_put(b"k1", &[("status", b"active")], None);
    assert_eq!(set.lookup_eq("status", b"active").len(), 1);

    // Update: old was "active", new is "inactive".
    set.on_put(
        b"k1",
        &[("status", b"inactive")],
        Some(&[("status", b"active")]),
    );
    assert!(set.lookup_eq("status", b"active").is_empty());
    assert_eq!(set.lookup_eq("status", b"inactive").len(), 1);
}

#[test]
fn index_set_on_delete_cleans_up() {
    let mut set = KvIndexSet::new();
    set.add_index("region", 0, COMPLETE);

    set.on_put(b"k1", &[("region", b"us")], None);
    set.on_put(b"k2", &[("region", b"us")], None);
    assert_eq!(set.lookup_eq("region", b"us").len(), 2);

    set.on_delete(b"k1", &[("region", b"us")]);
    assert_eq!(set.lookup_eq("region", b"us").len(), 1);
}

#[test]
fn write_amp_ratio() {
    let mut set = KvIndexSet::new();
    set.add_index("a", 0, COMPLETE);
    set.add_index("b", 1, COMPLETE);

    for i in 0..10 {
        let k = format!("k{i}");
        set.on_put(k.as_bytes(), &[("a", b"x"), ("b", b"y")], None);
    }
    // 10 PUTs, 2 index writes each = 20 index writes.
    assert!((set.write_amp_ratio() - 2.0).abs() < f64::EPSILON);
}

#[test]
fn unindexed_field_ignored() {
    let mut set = KvIndexSet::new();
    set.add_index("region", 0, COMPLETE);

    // PUT with a field that isn't indexed — should be ignored.
    let writes = set.on_put(b"k1", &[("name", b"alice")], None);
    assert_eq!(writes, 0);
}

#[test]
fn index_set_composite_on_put() {
    let mut set = KvIndexSet::new();
    set.add_composite_index(vec!["region".into(), "status".into()], vec![0, 1], COMPLETE);

    let writes = set.on_put(b"k1", &[("region", b"us"), ("status", b"active")], None);
    assert!(writes > 0);

    // Lookup via composite index.
    let ci = set
        .get_composite_index(&["region".into(), "status".into()])
        .expect("composite index was registered");
    let results = ci.lookup_eq(&[b"us", b"active"]);
    assert_eq!(results.len(), 1);
}

/// A row lacking a trailing composite field is filed with that field
/// NULL, so a prefix probe on the leading field finds it, and its delete
/// removes it.
#[test]
fn a_row_missing_a_composite_field_is_filed_as_null() {
    let mut set = KvIndexSet::new();
    set.add_composite_index(vec!["region".into(), "status".into()], vec![0, 1], COMPLETE);
    let fields = vec!["region".to_string(), "status".to_string()];

    set.on_put(b"k1", &[("region", b"us")], None);
    let ci = set.get_composite_index(&fields).expect("registered");
    assert_eq!(ci.lookup_prefix(&[b"us"]), vec![b"k1".as_slice()]);
    assert_eq!(ci.lookup_eq(&[b"us", NULL_KEY]), vec![b"k1".as_slice()]);

    set.on_delete(b"k1", &[("region", b"us")]);
    let ci = set.get_composite_index(&fields).expect("registered");
    assert!(ci.lookup_prefix(&[b"us"]).is_empty());
}

#[test]
fn index_set_composite_on_delete() {
    let mut set = KvIndexSet::new();
    set.add_composite_index(vec!["a".into(), "b".into()], vec![0, 1], COMPLETE);

    set.on_put(b"k1", &[("a", b"x"), ("b", b"y")], None);
    set.on_delete(b"k1", &[("a", b"x"), ("b", b"y")]);

    let ci = set
        .get_composite_index(&["a".into(), "b".into()])
        .expect("composite index was registered");
    assert!(ci.lookup_eq(&[b"x", b"y"]).is_empty());
}

#[test]
fn backfill_absent_pair_still_gets_inserted() {
    // old == new alone is not enough to elide — the pair must actually be
    // present. A row written before a backfill=false registration was never
    // indexed, so the next identical PUT has to insert it.
    let mut set = KvIndexSet::new();
    set.add_index("status", 0, COMPLETE);
    // No prior on_put — simulates backfill=false: this row exists but
    // was never run through the indexer.
    let writes = set.on_put(
        b"k1",
        &[("status", b"active")],
        Some(&[("status", b"active")]), // old == new, but never indexed
    );
    assert_eq!(
        writes, 1,
        "backfill=false: absent pair must insert, got {writes}"
    );
    assert_eq!(set.lookup_eq("status", b"active"), vec![b"k1".as_slice()]);
}

#[test]
fn composite_backfill_absent_pair_still_gets_inserted() {
    let mut set = KvIndexSet::new();
    set.add_composite_index(vec!["region".into(), "status".into()], vec![0, 1], COMPLETE);
    let writes = set.on_put(
        b"k1",
        &[("region", b"us-east"), ("status", b"active")],
        Some(&[("region", b"us-east"), ("status", b"active")]),
    );
    assert_eq!(
        writes, 1,
        "composite backfill=false: absent pair must insert"
    );
    let ci = set
        .get_composite_index(&["region".into(), "status".into()])
        .expect("composite index was registered");
    assert_eq!(ci.lookup_eq(&[b"us-east", b"active"]).len(), 1);
}

/// The export accessors must see exactly the indexes that were registered —
/// a checkpoint that iterated a partial view would publish rows whose index
/// registrations are missing.
#[test]
fn export_accessors_see_every_registration() {
    let mut set = KvIndexSet::new();
    set.add_index("region", 2, COMPLETE);
    set.add_composite_index(vec!["a".into(), "b".into()], vec![0, 1], COMPLETE);

    assert_eq!(set.field_indexes().len(), 1);
    assert_eq!(set.field_indexes()[0].field(), "region");
    assert_eq!(set.field_indexes()[0].field_position(), 2);
    assert_eq!(set.composite_indexes().len(), 1);
    assert_eq!(set.composite_indexes()[0].field_positions(), &[0, 1]);
    assert_eq!(
        set.field_indexes().len() + set.composite_indexes().len(),
        set.index_count()
    );
}
