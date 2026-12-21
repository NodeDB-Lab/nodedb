use super::*;
use nodedb_cluster::DescriptorKind;

fn id(name: &str) -> DescriptorId {
    DescriptorId::new(0, 1, DescriptorKind::Collection, name.to_string())
}

fn s(v: u64) -> DescriptorStamp {
    DescriptorStamp::version_only(v)
}

#[test]
fn record_sorts_and_dedupes() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("b"), s(2));
    set.record(id("a"), s(1));
    set.record(id("c"), s(3));
    set.record(id("a"), s(1)); // duplicate, no-op

    let names: Vec<&str> = set.iter().map(|(id, _)| id.name.as_str()).collect();
    assert_eq!(names, vec!["a", "b", "c"]);
    assert_eq!(set.len(), 3);
}

#[test]
fn record_different_kinds_coexist() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("orders"), s(1));
    set.record(
        DescriptorId::new(0, 1, DescriptorKind::Function, "orders".to_string()),
        s(1),
    );
    assert_eq!(set.len(), 2);
}

#[test]
fn same_name_in_different_databases_coexist_in_stable_order() {
    let mut set = DescriptorVersionSet::new();
    set.record(
        DescriptorId::new(9, 1, DescriptorKind::Collection, "orders"),
        s(2),
    );
    set.record(
        DescriptorId::new(3, 1, DescriptorKind::Collection, "orders"),
        s(1),
    );

    let entries: Vec<_> = set
        .iter()
        .map(|(id, version)| (id.database_id, version))
        .collect();
    assert_eq!(entries, vec![(3, 1), (9, 2)]);
}

fn policies(permission_tree: u64, rls: u64, redaction: u64) -> PolicyVersions {
    PolicyVersions {
        permission_tree,
        rls,
        redaction,
    }
}

#[test]
fn all_fresh_true_when_versions_match() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("a"), s(1));
    set.record(id("b"), s(2));
    let lookup = |id: &DescriptorId| match id.name.as_str() {
        "a" => Some(s(1)),
        "b" => Some(s(2)),
        _ => None,
    };
    assert!(set.all_fresh(lookup, policies(0, 0, 0)));
}

#[test]
fn all_fresh_false_on_version_mismatch() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("a"), s(1));
    set.record(id("b"), s(2));
    let lookup = |id: &DescriptorId| match id.name.as_str() {
        "a" => Some(s(1)),
        "b" => Some(s(3)), // bumped
        _ => None,
    };
    assert!(!set.all_fresh(lookup, policies(0, 0, 0)));
}

#[test]
fn unleased_entries_gate_freshness_but_not_iteration() {
    let array = DescriptorId::new(0, 1, DescriptorKind::Array, "scene".to_string());
    let mut set = DescriptorVersionSet::new();
    set.record_unleased(array.clone(), s(7));
    assert!(set.is_empty(), "lease admission iterates no unleased entry");
    assert!(set.all_fresh(|_| Some(s(7)), policies(0, 0, 0)));
    assert!(!set.all_fresh(|_| Some(s(8)), policies(0, 0, 0)));
    assert!(!set.all_fresh(|_| None, policies(0, 0, 0)));
}

#[test]
fn all_fresh_false_on_missing_descriptor() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("a"), s(1));
    let lookup = |_: &DescriptorId| None;
    assert!(!set.all_fresh(lookup, policies(0, 0, 0)));
}

#[test]
fn empty_set_is_always_fresh() {
    let set = DescriptorVersionSet::new();
    let lookup = |_: &DescriptorId| None;
    assert!(set.all_fresh(lookup, policies(0, 0, 0)));
}

#[test]
fn all_fresh_false_on_permission_tree_version_mismatch() {
    let mut set = DescriptorVersionSet::new();
    set.set_permission_tree_version(3);
    let lookup = |_: &DescriptorId| None;
    assert!(set.all_fresh(lookup, policies(3, 0, 0)));
    assert!(
        !set.all_fresh(lookup, policies(4, 0, 0)),
        "a revoked grant bumps the tenant's permission version, so a stale stamp must not read as fresh"
    );
}

#[test]
fn all_fresh_false_on_rls_version_mismatch() {
    let mut set = DescriptorVersionSet::new();
    set.set_rls_version(5);
    let lookup = |_: &DescriptorId| None;
    assert!(set.all_fresh(lookup, policies(0, 5, 0)));
    assert!(!set.all_fresh(lookup, policies(0, 6, 0)));
}

/// A redaction policy change must re-check the plan's column reads.
#[test]
fn all_fresh_false_on_redaction_version_mismatch() {
    let mut set = DescriptorVersionSet::new();
    set.set_redaction_version(2);
    let lookup = |_: &DescriptorId| None;
    assert!(set.all_fresh(lookup, policies(0, 0, 2)));
    assert!(!set.all_fresh(lookup, policies(0, 0, 3)));
}

#[test]
fn equal_sets_are_byte_equal_regardless_of_insert_order() {
    let mut a = DescriptorVersionSet::new();
    a.record(id("z"), s(1));
    a.record(id("a"), s(2));
    let mut b = DescriptorVersionSet::new();
    b.record(id("a"), s(2));
    b.record(id("z"), s(1));
    assert_eq!(a, b);
}

#[test]
fn duplicate_descriptor_with_different_versions_keeps_lower_version() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("a"), 1);
    set.record(id("a"), 2);
    assert_eq!(set.iter().next().map(|(_, v)| v), Some(1));
    assert!(!set.all_fresh(|_| Some(2), policies(0, 0, 0)));
    assert!(set.all_fresh(|_| Some(1), policies(0, 0, 0)));

    let mut rev = DescriptorVersionSet::new();
    rev.record(id("a"), 2);
    rev.record(id("a"), 1);
    assert_eq!(rev.iter().next().map(|(_, v)| v), Some(1));
}

#[test]
fn duplicate_descriptor_with_different_versions_keeps_lower_version() {
    let mut set = DescriptorVersionSet::new();
    set.record(id("a"), s(1));
    set.record(id("a"), s(2));
    assert_eq!(set.iter().next().map(|(_, v)| v), Some(s(1)));
    assert!(!set.all_fresh(|_| Some(s(2)), policies(0, 0, 0)));
    assert!(set.all_fresh(|_| Some(s(1)), policies(0, 0, 0)));

    let mut rev = DescriptorVersionSet::new();
    rev.record(id("a"), s(2));
    rev.record(id("a"), s(1));
    assert_eq!(rev.iter().next().map(|(_, v)| v), Some(s(1)));
}
