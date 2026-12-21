use nodedb_types::Surrogate;

use super::super::super::entry::NO_EXPIRY;
use super::super::types::KvHashTable;

fn table() -> KvHashTable {
    KvHashTable::new(16, 0.75, 4, 64)
}

fn value_at(t: &KvHashTable, key: &[u8], at: i64) -> Option<Vec<u8>> {
    t.get_at(key, at, 0).map(|row| row.value.to_vec())
}

#[test]
fn put_overwrite_delete_reinsert_read_at_each_ordinal() {
    let mut t = table();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 20);
    assert!(t.delete(b"k", 30));
    t.put(b"k", b"v3", NO_EXPIRY, Surrogate::new(1), 40);

    assert_eq!(value_at(&t, b"k", 9), None);
    assert_eq!(value_at(&t, b"k", 10), Some(b"v1".to_vec()));
    assert_eq!(value_at(&t, b"k", 25), Some(b"v2".to_vec()));
    assert_eq!(value_at(&t, b"k", 35), None, "deleted between 30 and 40");
    assert_eq!(value_at(&t, b"k", 40), Some(b"v3".to_vec()));
    assert_eq!(
        t.get(b"k", 0),
        Some(b"v3".as_slice()),
        "current read unchanged"
    );
}

#[test]
fn rows_at_includes_keys_deleted_after_the_cut() {
    let mut t = table();
    t.put(b"a", b"1", NO_EXPIRY, Surrogate::new(1), 10);
    t.put(b"b", b"2", NO_EXPIRY, Surrogate::new(2), 10);
    assert!(t.delete(b"b", 20));
    t.put(b"c", b"3", NO_EXPIRY, Surrogate::new(3), 30);

    let keys = |at| {
        let mut keys: Vec<Vec<u8>> = t
            .rows_at(at, 0, None)
            .iter()
            .map(|r| r.key.to_vec())
            .collect();
        keys.sort();
        keys
    };
    assert_eq!(keys(15), vec![b"a".to_vec(), b"b".to_vec()]);
    assert_eq!(keys(25), vec![b"a".to_vec()]);
    assert_eq!(keys(35), vec![b"a".to_vec(), b"c".to_vec()]);
}

#[test]
fn expiry_hides_a_version_at_the_read_wall_time() {
    let mut t = table();
    t.put(b"k", b"v", 5_000, Surrogate::new(1), 10);
    assert!(t.get_at(b"k", 10, 4_999).is_some());
    assert!(t.get_at(b"k", 10, 5_000).is_none());
}

#[test]
fn all_versions_lists_each_key_oldest_first() {
    let mut t = table();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 20);
    t.put(b"gone", b"x", NO_EXPIRY, Surrogate::new(2), 5);
    assert!(t.delete(b"gone", 6));
    let rows = t.all_versions(None);
    let summary: Vec<(&[u8], i64, Option<i64>)> =
        rows.iter().map(|r| (r.key, r.sys_from, r.sys_to)).collect();
    assert_eq!(
        summary,
        vec![
            (&b"k"[..], 10, Some(20)),
            (&b"k"[..], 20, None),
            (&b"gone"[..], 5, Some(6)),
        ]
    );
}
