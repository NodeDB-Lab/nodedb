use super::*;
use crate::engine::kv::KvPutParams;
use crate::engine::kv::test_support::row_surrogate;

fn engine() -> KvEngine {
    KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024)
}

/// Put `key = value` in one apply scope fixed at `ordinal`.
fn put_at(e: &mut KvEngine, key: &[u8], value: &[u8], ordinal: i64) {
    let guard = e.open_write_scope(Some(ordinal));
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key,
        value,
        ttl_ms: 0,
        now_ms: 1_000,
        surrogate: row_surrogate(key),
    })
    .expect("a bound row writes");
    e.close_write_scope(guard);
}

fn delete_at(e: &mut KvEngine, key: &[u8], ordinal: i64) {
    let guard = e.open_write_scope(Some(ordinal));
    e.delete(0, 1, "c", &[key.to_vec()], 1_000);
    e.close_write_scope(guard);
}

fn pinned(ordinal: i64) -> SystemTimeScope {
    SystemTimeScope::Pinned {
        ordinal,
        cut_marker: 0,
    }
}

fn get(e: &KvEngine, key: &[u8], scope: SystemTimeScope) -> Option<Vec<u8>> {
    e.get_at(0, 1, "c", key, scope, 1_000).map(|(v, _)| v)
}

fn scan_keys(e: &KvEngine, scope: SystemTimeScope) -> Vec<Vec<u8>> {
    let (rows, next) = e.scan_at(KvVersionedScan {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        cursor: &[],
        count: usize::MAX,
        now_ms: 1_000,
        match_pattern: None,
        surrogate_ceiling: None,
        system_time: scope,
    });
    assert!(next.is_empty());
    let mut keys: Vec<Vec<u8>> = rows.into_iter().map(|r| r.key).collect();
    keys.sort();
    keys
}

/// A key's version at a cut carries the ordinal that set it.
#[test]
fn a_key_version_carries_the_ordinal_that_set_it() {
    let mut e = engine();
    put_at(&mut e, b"k", b"v1", 100);
    put_at(&mut e, b"k", b"v2", 200);
    let stamp = |scope| {
        e.version_of_key(0, 1, "c", b"k", scope, 1_000)
            .map(|row| (row.value, row.sys_from, row.expire_at_ms))
    };
    assert_eq!(stamp(pinned(150)), Some((b"v1".to_vec(), 100, 0)));
    assert_eq!(
        stamp(SystemTimeScope::Current),
        Some((b"v2".to_vec(), 200, 0))
    );
    assert_eq!(stamp(pinned(50)), None);
}

#[test]
fn reads_at_each_cut_across_put_overwrite_delete_reinsert() {
    let mut e = engine();
    put_at(&mut e, b"k", b"v1", 100);
    put_at(&mut e, b"k", b"v2", 200);
    delete_at(&mut e, b"k", 300);
    put_at(&mut e, b"k", b"v3", 400);

    assert_eq!(get(&e, b"k", pinned(99)), None);
    assert_eq!(get(&e, b"k", pinned(150)), Some(b"v1".to_vec()));
    assert_eq!(get(&e, b"k", pinned(250)), Some(b"v2".to_vec()));
    assert_eq!(get(&e, b"k", pinned(350)), None);
    assert_eq!(get(&e, b"k", pinned(450)), Some(b"v3".to_vec()));
    assert_eq!(
        get(&e, b"k", SystemTimeScope::Current),
        Some(b"v3".to_vec())
    );
    assert_eq!(e.get(0, 1, "c", b"k", 1_000), Some(b"v3".to_vec()));
}

#[test]
fn scan_at_a_cut_sees_rows_deleted_after_it() {
    let mut e = engine();
    put_at(&mut e, b"a", b"1", 100);
    put_at(&mut e, b"b", b"2", 100);
    delete_at(&mut e, b"b", 200);
    put_at(&mut e, b"c", b"3", 300);
    assert_eq!(
        scan_keys(&e, pinned(150)),
        vec![b"a".to_vec(), b"b".to_vec()]
    );
    assert_eq!(scan_keys(&e, pinned(250)), vec![b"a".to_vec()]);
    assert_eq!(
        scan_keys(&e, SystemTimeScope::Current),
        vec![b"a".to_vec(), b"c".to_vec()]
    );
    assert_eq!(scan_keys(&e, SystemTimeScope::AllVersions).len(), 3);
}

#[test]
fn a_scan_pages_by_cursor() {
    let mut e = engine();
    for i in 0..5u8 {
        put_at(&mut e, &[i], b"v", 100);
    }
    let mut cursor = Vec::new();
    let mut seen = 0;
    loop {
        let (rows, next) = e.scan_at(KvVersionedScan {
            database_id: 0,
            tenant_id: 1,
            collection: "c",
            cursor: &cursor,
            count: 2,
            now_ms: 1_000,
            match_pattern: None,
            surrogate_ceiling: None,
            system_time: pinned(100),
        });
        seen += rows.len();
        if next.is_empty() {
            break;
        }
        cursor = next;
    }
    assert_eq!(seen, 5);
}

#[test]
fn an_expiry_reap_ends_the_version_and_keeps_it_for_earlier_cuts() {
    let mut e = engine();
    let guard = e.open_write_scope(Some(100));
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"s",
        value: b"live",
        ttl_ms: 500,
        now_ms: 1_000,
        surrogate: row_surrogate(b"s"),
    })
    .expect("a bound row writes");
    e.close_write_scope(guard);

    let reaped = e.tick_expiry(10_000);
    assert_eq!(reaped.len(), 1);
    assert_eq!(get(&e, b"s", SystemTimeScope::Current), None);
    assert_eq!(
        get(&e, b"s", pinned(150)),
        Some(b"live".to_vec()),
        "a cut before the reap reads the value its wall time had not expired"
    );
}

/// Every version of `key`, oldest first, as `(sys_from, sys_to)`.
fn intervals(e: &KvEngine, key: &[u8]) -> Vec<(i64, Option<i64>)> {
    let (rows, _) = e.scan_at(KvVersionedScan {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        cursor: &[],
        count: usize::MAX,
        now_ms: 1_000,
        match_pattern: None,
        surrogate_ceiling: None,
        system_time: SystemTimeScope::AllVersions,
    });
    let mut out: Vec<(i64, Option<i64>)> = rows
        .into_iter()
        .filter(|row| row.key == key)
        .map(|row| (row.sys_from, row.sys_to))
        .collect();
    out.sort();
    out
}

fn put_with_ttl(e: &mut KvEngine, ordinal: i64) {
    let guard = e.open_write_scope(Some(ordinal));
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "c",
        key: b"s",
        value: b"live",
        ttl_ms: 500,
        now_ms: 1_000,
        surrogate: row_surrogate(b"s"),
    })
    .expect("a bound row writes");
    e.close_write_scope(guard);
}

/// A reap ends the version at the last ordinal of its expiry millisecond,
/// whenever the reap runs, so two replicas that reap at different times
/// hold the same versions.
#[test]
fn an_expiry_reap_ends_the_version_at_its_expiry_instant() {
    let expiry = nodedb_types::ms_to_ordinal_upper(1_500);
    for reap_at in [1_500, 10_000, 99_000] {
        let mut e = engine();
        put_with_ttl(&mut e, 100);
        assert_eq!(e.tick_expiry(reap_at).len(), 1);
        assert_eq!(intervals(&e, b"s"), vec![(100, Some(expiry))]);
    }
}

/// A reap whose expiry instant sits at or below the version's own
/// ordinal ends it one above that ordinal.
#[test]
fn an_expiry_reap_rises_above_the_versions_ordinal() {
    let mut e = engine();
    let ahead = nodedb_types::ms_to_ordinal_upper(9_000);
    put_with_ttl(&mut e, ahead);
    assert_eq!(e.tick_expiry(10_000).len(), 1);
    assert_eq!(intervals(&e, b"s"), vec![(ahead, Some(ahead + 1))]);
}

/// A key a delete ended takes a new version that starts at the delete,
/// even when the write's ordinal sits below it, so its versions never
/// overlap.
#[test]
fn a_reinsert_below_a_delete_starts_at_it() {
    let mut e = engine();
    put_at(&mut e, b"k", b"v1", 100);
    delete_at(&mut e, b"k", 300);
    put_at(&mut e, b"k", b"v2", 200);
    assert_eq!(intervals(&e, b"k"), vec![(100, Some(300)), (300, None)]);
    assert_eq!(get(&e, b"k", pinned(299)), Some(b"v1".to_vec()));
    assert_eq!(get(&e, b"k", pinned(300)), Some(b"v2".to_vec()));
}

#[test]
fn purge_keeps_the_version_visible_at_the_horizon() {
    let mut e = engine();
    put_at(&mut e, b"k", b"v1", 100);
    put_at(&mut e, b"k", b"v2", 200);
    put_at(&mut e, b"k", b"v3", 300);
    put_at(&mut e, b"gone", b"x", 100);
    delete_at(&mut e, b"gone", 150);

    assert_eq!(e.purge_kv_versions_below(0, 1, "c", 250), 2);
    assert_eq!(
        get(&e, b"k", pinned(250)),
        Some(b"v2".to_vec()),
        "visible at the horizon"
    );
    assert_eq!(
        get(&e, b"k", pinned(150)),
        None,
        "below the horizon is gone"
    );
    assert_eq!(
        get(&e, b"gone", pinned(120)),
        None,
        "a key deleted below the horizon leaves"
    );
    assert_eq!(
        get(&e, b"k", SystemTimeScope::Current),
        Some(b"v3".to_vec())
    );
}
