use nodedb_types::{Surrogate, SystemTimeScope};

use super::*;
use crate::engine::kv::KvPutParams;

const NOW: u64 = 1_000_000;

fn engine() -> KvEngine {
    KvEngine::new(NOW, 16, 0.75, 4, 64, 1000, 1024)
}

fn target(key: &[u8]) -> KvKeyRef<'_> {
    KvKeyRef {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key,
    }
}

fn put_at(e: &mut KvEngine, key: &[u8], value: &[u8], expire_at_ms: u64, ordinal: i64) {
    let scope = e.open_write_scope(Some(ordinal));
    e.put_with_absolute_expiry(
        KvPutParams {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            key,
            value,
            ttl_ms: 0,
            now_ms: NOW,
            surrogate: Surrogate::new(3),
        },
        expire_at_ms,
    )
    .expect("put");
    e.close_write_scope(scope);
}

fn at(e: &KvEngine, ordinal: i64) -> Option<Vec<u8>> {
    e.get_at(
        0,
        1,
        "c",
        b"k",
        SystemTimeScope::Pinned {
            ordinal,
            cut_marker: 0,
        },
        NOW,
    )
    .map(|(value, _)| value)
}

/// A reversed overwrite leaves the key exactly as before: its newest
/// ordinal, its history, its expiry, and every read at a cut.
#[test]
fn a_reversed_overwrite_restores_the_newest_ordinal_and_history() {
    let mut e = engine();
    put_at(&mut e, b"k", b"v0", NOW + 5_000, 100);
    let prior = e.stored_image(0, 1, "c", b"k");
    let history = e.key_history(0, 1, "c", b"k");
    put_at(&mut e, b"k", b"v1", 0, 200);
    e.restore_key_version(target(b"k"), prior.as_ref())
        .expect("restore");
    assert_eq!(e.key_newest_ordinal(0, 1, "c", b"k"), Some(100));
    assert_eq!(e.key_history(0, 1, "c", b"k"), history);
    assert_eq!(e.stored_image(0, 1, "c", b"k"), prior);
    assert_eq!(at(&e, 250).as_deref(), Some(&b"v0"[..]));
    assert_eq!(at(&e, 99), None);
}

/// A reversed delete reinstalls the row at its own ordinal, and a
/// reversed insert removes the key without a version.
#[test]
fn a_reversed_delete_and_insert_leave_no_version_behind() {
    let mut e = engine();
    put_at(&mut e, b"k", b"v0", 0, 100);
    let prior = e.stored_image(0, 1, "c", b"k");
    let scope = e.open_write_scope(Some(300));
    e.delete(0, 1, "c", &[b"k".to_vec()], NOW);
    e.close_write_scope(scope);
    e.restore_key_version(target(b"k"), prior.as_ref())
        .expect("restore");
    assert_eq!(e.key_newest_ordinal(0, 1, "c", b"k"), Some(100));
    assert!(e.key_history(0, 1, "c", b"k").is_empty());

    let before = e.stored_image(0, 1, "c", b"x");
    assert_eq!(before, None);
    put_at(&mut e, b"x", b"x", 0, 400);
    e.restore_key_version(target(b"x"), None).expect("restore");
    assert_eq!(e.key_newest_ordinal(0, 1, "c", b"x"), None);
}
