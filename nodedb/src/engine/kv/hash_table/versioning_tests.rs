use nodedb_types::Surrogate;

use super::super::super::entry::NO_EXPIRY;
use super::super::types::KvHashTable;

fn table() -> KvHashTable {
    KvHashTable::new(16, 0.75, 4, 64)
}

#[test]
fn overwrite_moves_the_old_version_into_history() {
    let mut t = table();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 20);
    let ended = t.history().versions_of(b"k");
    assert_eq!(ended.len(), 1);
    assert_eq!((ended[0].sys_from, ended[0].sys_to), (10, 20));
    assert_eq!(ended[0].value, b"v1");
    assert_eq!(t.get(b"k", 0), Some(b"v2".as_slice()));
}

#[test]
fn a_rewrite_at_the_same_ordinal_keeps_no_history() {
    let mut t = table();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 10);
    assert!(t.history().is_empty());
}

#[test]
fn delete_ends_the_version_at_the_delete() {
    let mut t = table();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    assert!(t.delete(b"k", 15));
    assert_eq!(t.len(), 0);
    let ended = t.history().versions_of(b"k");
    assert_eq!((ended[0].sys_from, ended[0].sys_to), (10, 15));
}

#[test]
fn retire_all_moves_every_row_into_history() {
    let mut t = table();
    for i in 0..20u8 {
        t.put(&[i], &[i], NO_EXPIRY, Surrogate::new(u32::from(i) + 1), 5);
    }
    assert_eq!(t.retire_all(9), 20);
    assert_eq!(t.len(), 0);
    assert_eq!(t.history().version_count(), 20);
    assert_eq!(t.max_ordinal(), Some(9));
}

#[test]
fn entry_bytes_track_inserts_overwrites_and_deletes() {
    let mut t = table();
    let empty = t.mem_usage();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 10);
    assert!(t.delete(b"k", 10));
    assert_eq!(
        t.mem_usage(),
        empty,
        "a same-ordinal put and delete keep no bytes"
    );
}
