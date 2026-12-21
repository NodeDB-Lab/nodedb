use super::*;

#[test]
fn field_index_insert_and_lookup() {
    let mut idx = KvFieldIndex::new("region", 2, IndexCoverage::Complete);
    idx.insert(b"us-east".to_vec(), b"key1".to_vec());
    idx.insert(b"us-east".to_vec(), b"key2".to_vec());
    idx.insert(b"eu-west".to_vec(), b"key3".to_vec());

    let results = idx.lookup_eq(b"us-east");
    assert_eq!(results.len(), 2);
    assert!(results.contains(&b"key1".as_slice()));
    assert!(results.contains(&b"key2".as_slice()));

    let results = idx.lookup_eq(b"eu-west");
    assert_eq!(results.len(), 1);

    let results = idx.lookup_eq(b"ap-south");
    assert!(results.is_empty());
}

#[test]
fn field_index_remove() {
    let mut idx = KvFieldIndex::new("status", 1, IndexCoverage::Complete);
    idx.insert(b"active".to_vec(), b"k1".to_vec());
    idx.insert(b"active".to_vec(), b"k2".to_vec());

    assert!(idx.remove(b"active", b"k1"));
    assert_eq!(idx.lookup_eq(b"active").len(), 1);

    assert!(idx.remove(b"active", b"k2"));
    assert!(idx.lookup_eq(b"active").is_empty());
    assert_eq!(idx.distinct_values(), 0);

    // Remove nonexistent.
    assert!(!idx.remove(b"active", b"k3"));
}

#[test]
fn field_index_range_lookup() {
    let mut idx = KvFieldIndex::new("score", 0, IndexCoverage::Complete);
    for i in 0u32..10 {
        idx.insert(i.to_be_bytes().to_vec(), format!("k{i}").into_bytes());
    }

    // Range [3, 7)
    let results = idx.lookup_range(Some(&3u32.to_be_bytes()), Some(&7u32.to_be_bytes()));
    assert_eq!(results.len(), 4); // 3, 4, 5, 6
}

/// `entries()` is what the checkpoint persists; it must expose every
/// (value, primary key) pair the lookups can see, or a restored index would
/// silently come back short.
#[test]
fn entries_expose_every_indexed_pair() {
    let mut idx = KvFieldIndex::new("region", 0, IndexCoverage::Complete);
    idx.insert(b"us".to_vec(), b"k1".to_vec());
    idx.insert(b"us".to_vec(), b"k2".to_vec());
    idx.insert(b"eu".to_vec(), b"k3".to_vec());

    let pairs: usize = idx.entries().values().map(|pks| pks.len()).sum();
    assert_eq!(pairs, idx.entry_count());
    assert_eq!(idx.entries().len(), 2, "two distinct values");
}
