use super::*;
use crate::engine::kv::KvPutParams;
use crate::engine::kv::test_support::row_surrogate;

fn make_engine() -> KvEngine {
    KvEngine::new(1000, 16, 0.75, 4, 64, 1000, 1024)
}

fn put(e: &mut KvEngine, collection: &str, key: &[u8]) {
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection,
        key,
        value: b"v",
        ttl_ms: 0,
        now_ms: 1000,
        surrogate: row_surrogate(key),
    })
    .expect("a bound row writes");
}

#[test]
fn put_bumps_epoch() {
    let mut e = make_engine();
    assert_eq!(e.write_epoch(0, 1, "c"), 0);
    put(&mut e, "c", b"k");
    assert_eq!(e.write_epoch(0, 1, "c"), 1);
    put(&mut e, "c", b"k");
    assert_eq!(e.write_epoch(0, 1, "c"), 2);
}

#[test]
fn get_does_not_bump_epoch() {
    let mut e = make_engine();
    put(&mut e, "c", b"k");
    let epoch = e.write_epoch(0, 1, "c");
    let _ = e.get(0, 1, "c", b"k", 1000);
    assert_eq!(e.write_epoch(0, 1, "c"), epoch, "a read must not bump");
}

#[test]
fn truncate_bumps_epoch() {
    let mut e = make_engine();
    put(&mut e, "c", b"k");
    let before = e.write_epoch(0, 1, "c");
    e.truncate(0, 1, "c");
    assert!(
        e.write_epoch(0, 1, "c") > before,
        "truncate must bump the epoch"
    );
}

#[test]
fn per_table_isolation() {
    let mut e = make_engine();
    put(&mut e, "a", b"k");
    assert_eq!(e.write_epoch(0, 1, "a"), 1);
    assert_eq!(e.write_epoch(0, 1, "b"), 0, "an untouched table stays at 0");
}
