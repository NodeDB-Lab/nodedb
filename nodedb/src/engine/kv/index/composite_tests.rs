use super::*;

#[test]
fn composite_index_insert_and_exact_lookup() {
    let mut ci = KvCompositeIndex::new(
        vec!["region".into(), "status".into()],
        vec![0, 1],
        IndexCoverage::Complete,
    );
    ci.insert(&[b"us-east", b"active"], b"k1".to_vec());
    ci.insert(&[b"us-east", b"inactive"], b"k2".to_vec());
    ci.insert(&[b"eu-west", b"active"], b"k3".to_vec());

    let results = ci.lookup_eq(&[b"us-east", b"active"]);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], b"k1");

    let results = ci.lookup_eq(&[b"eu-west", b"active"]);
    assert_eq!(results.len(), 1);
    assert_eq!(results[0], b"k3");

    // Non-matching returns empty.
    assert!(ci.lookup_eq(&[b"ap-south", b"active"]).is_empty());
}

#[test]
fn composite_index_prefix_lookup() {
    let mut ci = KvCompositeIndex::new(
        vec!["region".into(), "status".into()],
        vec![0, 1],
        IndexCoverage::Complete,
    );
    ci.insert(&[b"us-east", b"active"], b"k1".to_vec());
    ci.insert(&[b"us-east", b"inactive"], b"k2".to_vec());
    ci.insert(&[b"eu-west", b"active"], b"k3".to_vec());

    // Prefix lookup on leading field only.
    let results = ci.lookup_prefix(&[b"us-east"]);
    assert_eq!(results.len(), 2);
}

#[test]
fn composite_index_prefix_lookup_respects_field_boundary() {
    let mut ci = KvCompositeIndex::new(
        vec!["region".into(), "status".into()],
        vec![0, 1],
        IndexCoverage::Complete,
    );
    ci.insert(&[b"us", b"active"], b"k1".to_vec());
    ci.insert(&[b"us-east", b"active"], b"k2".to_vec());
    ci.insert(&[b"us-west", b"inactive"], b"k3".to_vec());

    assert_eq!(ci.lookup_prefix(&[b"us"]), vec![b"k1".as_slice()]);
    assert_eq!(
        ci.lookup_prefix(&[b"us", b"active"]),
        vec![b"k1".as_slice()]
    );
    assert!(ci.lookup_prefix(&[b"us", b"act"]).is_empty());
    assert_eq!(ci.lookup_prefix(&[]).len(), 3);
}

#[test]
fn composite_index_remove() {
    let mut ci = KvCompositeIndex::new(
        vec!["a".into(), "b".into()],
        vec![0, 1],
        IndexCoverage::Complete,
    );
    ci.insert(&[b"x", b"y"], b"k1".to_vec());
    assert_eq!(ci.entry_count(), 1);

    assert!(ci.remove(&[b"x", b"y"], b"k1"));
    assert_eq!(ci.entry_count(), 0);
}

/// The checkpoint export/restore pair is `entries()` → `insert_raw()`. It
/// must reproduce an index that answers lookups identically, including for
/// a value containing the `\0` byte that `build_key` uses as its separator
/// — the case that makes rebuilding from split-apart values unsound.
#[test]
fn raw_entries_roundtrip_reproduces_lookups() {
    let mut ci = KvCompositeIndex::new(
        vec!["a".into(), "b".into()],
        vec![0, 1],
        IndexCoverage::Complete,
    );
    ci.insert(&[b"x", b"y"], b"k1".to_vec());
    ci.insert(&[b"x\0z", b"y"], b"k2".to_vec());

    let exported: Vec<(Vec<u8>, Vec<u8>)> = ci
        .entries()
        .iter()
        .flat_map(|(key, pks)| pks.iter().map(|pk| (key.clone(), pk.clone())))
        .collect();

    let mut restored = KvCompositeIndex::new(
        vec!["a".into(), "b".into()],
        vec![0, 1],
        IndexCoverage::Complete,
    );
    for (key, pk) in exported {
        restored.insert_raw(key, pk);
    }

    assert_eq!(restored.lookup_eq(&[b"x", b"y"]), vec![b"k1".as_slice()]);
    assert_eq!(restored.lookup_eq(&[b"x\0z", b"y"]), vec![b"k2".as_slice()]);
    assert_eq!(restored.entry_count(), ci.entry_count());
}
