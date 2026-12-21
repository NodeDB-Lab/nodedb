use nodedb_types::Surrogate;

use super::super::super::entry::NO_EXPIRY;
use super::*;

fn table() -> KvHashTable {
    KvHashTable::new(16, 0.75, 4, 64)
}

fn prior(value: &[u8], sys_from: i64) -> LiveVersion<'_> {
    LiveVersion {
        value,
        expire_at_ms: NO_EXPIRY,
        surrogate: Surrogate::new(1),
        sys_from,
    }
}

#[test]
fn a_reversed_overwrite_leaves_no_phantom_version() {
    let mut t = table();
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    let bytes = t.mem_usage();
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 20);
    let removed = t.restore_version(b"k", Some(prior(b"v1", 10)));
    assert_eq!(removed.as_deref(), Some(&b"v2"[..]));
    assert_eq!(t.get(b"k", 0), Some(&b"v1"[..]));
    assert_eq!(t.newest_ordinal_of(b"k"), Some(10));
    assert!(t.history().is_empty(), "the ended version leaves");
    assert_eq!(t.mem_usage(), bytes);
}

#[test]
fn a_reversed_delete_puts_the_row_back_at_its_own_start() {
    let mut t = table();
    t.put(b"k", b"v0", NO_EXPIRY, Surrogate::new(1), 5);
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 10);
    assert!(t.delete(b"k", 20));
    t.restore_version(b"k", Some(prior(b"v1", 10)));
    assert_eq!(t.newest_ordinal_of(b"k"), Some(10));
    let ended = t.history().versions_of(b"k");
    assert_eq!(ended.len(), 1, "the older history stays");
    assert_eq!((ended[0].sys_from, ended[0].sys_to), (5, 10));
    assert_eq!(t.key_for_surrogate(Surrogate::new(1)), Some(&b"k"[..]));
}

#[test]
fn a_reversed_insert_removes_the_key_and_keeps_its_history() {
    let mut t = table();
    t.put(b"k", b"v0", NO_EXPIRY, Surrogate::new(1), 5);
    assert!(t.delete(b"k", 8));
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 20);
    t.restore_version(b"k", None);
    assert_eq!(t.len(), 0);
    assert_eq!(t.newest_ordinal_of(b"k"), Some(8));
    assert_eq!(t.history().version_count(), 1);
}

#[test]
fn two_reversed_writes_of_one_ordinal_restore_the_first_state() {
    let mut t = table();
    t.put(b"k", b"v0", NO_EXPIRY, Surrogate::new(1), 5);
    t.put(b"k", b"v1", NO_EXPIRY, Surrogate::new(1), 20);
    t.put(b"k", b"v2", NO_EXPIRY, Surrogate::new(1), 20);
    t.restore_version(b"k", Some(prior(b"v1", 20)));
    t.restore_version(b"k", Some(prior(b"v0", 5)));
    assert_eq!(t.get(b"k", 0), Some(&b"v0"[..]));
    assert_eq!(t.newest_ordinal_of(b"k"), Some(5));
    assert!(t.history().is_empty());
}
