use super::super::value::VersionedScanParams;
use super::*;

fn open_temp() -> (SparseEngine, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let engine = SparseEngine::open(&dir.path().join("v.redb")).unwrap();
    (engine, dir)
}

fn key(surrogate: u32) -> StorageKey {
    StorageKey::for_surrogate(nodedb_types::Surrogate::new(surrogate))
}

fn put(e: &SparseEngine, coll: &str, id: u32, sys_from: i64, body: &[u8]) {
    e.versioned_put(VersionedPut {
        database_id: 1,
        tenant: 1,
        coll,
        doc_id: &key(id),
        sys_from,
        valid_from_ms: 0,
        valid_until_ms: i64::MAX,
        body,
    })
    .unwrap();
}

fn put_valid(
    e: &SparseEngine,
    coll: &str,
    id: u32,
    sys_from: i64,
    valid_from: i64,
    valid_until: i64,
    body: &[u8],
) {
    e.versioned_put(VersionedPut {
        database_id: 1,
        tenant: 1,
        coll,
        doc_id: &key(id),
        sys_from,
        valid_from_ms: valid_from,
        valid_until_ms: valid_until,
        body,
    })
    .unwrap();
}

#[test]
fn put_and_read_current() {
    let (e, _d) = open_temp();
    put(&e, "users", 1, 100, b"v1");
    let got = e.versioned_get_current(1, 1, "users", &key(1)).unwrap();
    assert_eq!(got.as_deref(), Some(b"v1" as &[u8]));
}

#[test]
fn ceiling_picks_newest_le_cutoff() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"a");
    put(&e, "c", 1, 200, b"b");
    put(&e, "c", 1, 300, b"c");
    assert_eq!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(150), None)
            .unwrap()
            .as_deref(),
        Some(b"a" as &[u8])
    );
    assert_eq!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(250), None)
            .unwrap()
            .as_deref(),
        Some(b"b" as &[u8])
    );
    assert_eq!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(400), None)
            .unwrap()
            .as_deref(),
        Some(b"c" as &[u8])
    );
}

#[test]
fn ceiling_before_first_version_is_none() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 200, b"x");
    assert!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(100), None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn tombstone_hides_row_at_and_after_cutoff() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"x");
    e.versioned_tombstone(1, 1, "c", &key(1), 200).unwrap();
    assert_eq!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(150), None)
            .unwrap()
            .as_deref(),
        Some(b"x" as &[u8])
    );
    assert!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(250), None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn valid_time_predicate_skips_out_of_window_versions() {
    let (e, _d) = open_temp();
    put_valid(&e, "c", 1, 10, 0, 100, b"v1");
    put_valid(&e, "c", 1, 20, 200, 300, b"v2");
    // valid-time hole at 150: neither version applies.
    assert!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(10_000), Some(150))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(10_000), Some(50))
            .unwrap()
            .as_deref(),
        Some(b"v1" as &[u8])
    );
    assert_eq!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(10_000), Some(250))
            .unwrap()
            .as_deref(),
        Some(b"v2" as &[u8])
    );
}

#[test]
fn gdpr_erase_preserves_history_structure_but_hides_body() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"pii");
    put(&e, "c", 1, 200, b"more-pii");
    let n = e.versioned_gdpr_erase(1, 1, "c", &key(1)).unwrap();
    assert_eq!(n, 2);
    assert!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(150), None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn scan_returns_latest_per_doc_id() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"a1");
    put(&e, "c", 1, 200, b"a2");
    put(&e, "c", 2, 150, b"b1");
    let all = e
        .versioned_scan_as_of(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: None,
                limit: 100,
            },
            &|_: &StorageKey, _: &[u8]| true,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    let find = |id: StorageKey| {
        all.iter()
            .find(|(k, _)| *k == id)
            .map(|(_, v)| v.as_slice())
    };
    assert_eq!(find(key(1)), Some(b"a2" as &[u8]));
    assert_eq!(find(key(2)), Some(b"b1" as &[u8]));
}

#[test]
fn scan_all_returns_every_version_in_system_time_order() {
    let (e, _d) = open_temp();
    // One document updated three times under different system times.
    put(&e, "c", 1, 100, b"a1");
    put(&e, "c", 1, 200, b"a2");
    put(&e, "c", 1, 300, b"a3");
    // A second document interleaved by system time.
    put(&e, "c", 2, 150, b"b1");

    let all = e
        .versioned_scan_all(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: None,
                limit: 100,
            },
            &|_: &StorageKey, _: &[u8]| true,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    // Every version is present (no newest-per-id collapse).
    assert_eq!(all.len(), 4);
    // Ascending by system time globally.
    let times: Vec<i64> = all.iter().map(|r| r.system_from).collect();
    assert_eq!(times, vec![100, 150, 200, 300]);
    // System-time and body line up per version.
    let row_of = |r: &VersionedRow| (r.doc_id, r.system_from, r.body.clone());
    assert_eq!(row_of(&all[0]), (key(1), 100, b"a1".to_vec()));
    assert_eq!(row_of(&all[1]), (key(2), 150, b"b1".to_vec()));
    assert_eq!(row_of(&all[2]), (key(1), 200, b"a2".to_vec()));
    assert_eq!(row_of(&all[3]), (key(1), 300, b"a3".to_vec()));
}

#[test]
fn scan_all_emits_tombstoned_versions_as_deletes() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"a1");
    e.versioned_tombstone(1, 1, "c", &key(1), 200).unwrap();
    put(&e, "c", 1, 300, b"a3");
    let all = e
        .versioned_scan_all(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: None,
                limit: 100,
            },
            &|_: &StorageKey, _: &[u8]| true,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    // The tombstone version is a delete row between the live versions.
    let times: Vec<i64> = all.iter().map(|r| r.system_from).collect();
    assert_eq!(times, vec![100, 200, 300]);
    let delete = &all[1];
    assert!(delete.deleted && !all[0].deleted && !all[2].deleted);
    assert_eq!(
        delete.body,
        b"a1".to_vec(),
        "the body of the version it closes"
    );
    assert_eq!(
        (delete.valid_from_ms, delete.valid_until_ms),
        (i64::MIN, i64::MIN),
        "a delete version has an empty valid interval"
    );

    // A valid-time point never falls in an empty interval.
    let at_valid = e
        .versioned_scan_all(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: Some(0),
                limit: 100,
            },
            &|_: &StorageKey, _: &[u8]| true,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    assert!(at_valid.iter().all(|r| !r.deleted));
}

#[test]
fn scan_all_pushes_predicate_down_so_limit_counts_matches() {
    // The audit-log handler must not fetch a capped window then filter —
    // that silently under-returns for a selective predicate. The predicate
    // must apply inside the scan, before `limit` truncation, so `limit`
    // counts MATCHING versions — not raw scanned rows.
    let (e, _d) = open_temp();
    for i in 0..10i64 {
        put(&e, "c", 1, 100 + i, format!("v{i}").as_bytes());
    }
    // Match only odd-suffixed bodies: v1, v3, v5, v7, v9.
    let odd =
        |_: &StorageKey, body: &[u8]| body.last().map(|b| (b - b'0') % 2 == 1).unwrap_or(false);

    let rows = e
        .versioned_scan_all(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: None,
                limit: 3,
            },
            &odd,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    assert_eq!(
        rows.len(),
        3,
        "limit must count matching versions, not scanned rows"
    );
    let bodies: Vec<Vec<u8>> = rows.into_iter().map(|r| r.body).collect();
    // Oldest three matches in ascending system-time order.
    assert_eq!(bodies, vec![b"v1".to_vec(), b"v3".to_vec(), b"v5".to_vec()]);
}

#[test]
fn scan_as_of_pushes_predicate_down_so_limit_counts_matches() {
    // Same regression for the point-in-time (newest-per-doc) scan: the `limit`
    // early-stop must count matching documents, so a selective filter cannot
    // make the scan return fewer rows than exist.
    let (e, _d) = open_temp();
    for (i, id) in [1u32, 2, 3, 4, 5, 6].iter().enumerate() {
        put(&e, "c", *id, 100 + i as i64, format!("x{i}").as_bytes());
    }
    // Match only even-suffixed bodies: x0 (id 1), x2 (id 3), x4 (id 5).
    let even = |_: &StorageKey, body: &[u8]| {
        body.last()
            .map(|b| (b - b'0').is_multiple_of(2))
            .unwrap_or(false)
    };

    let rows = e
        .versioned_scan_as_of(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: None,
                limit: 2,
            },
            &even,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    assert_eq!(
        rows.len(),
        2,
        "limit must count matching docs, not scanned rows"
    );
    for (_, body) in &rows {
        assert_eq!(
            (body.last().unwrap() - b'0') % 2,
            0,
            "only even-suffixed docs match"
        );
    }
}

#[test]
fn scan_as_of_hides_tombstoned_rows() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"a1");
    e.versioned_tombstone(1, 1, "c", &key(1), 200).unwrap();
    let at_150 = e
        .versioned_scan_as_of(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: Some(150),
                valid_at_ms: None,
                limit: 100,
            },
            &|_: &StorageKey, _: &[u8]| true,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    assert_eq!(at_150.len(), 1);
    let at_250 = e
        .versioned_scan_as_of(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: Some(250),
                valid_at_ms: None,
                limit: 100,
            },
            &|_: &StorageKey, _: &[u8]| true,
            &crate::engine::sparse::scan_stop::never_stop,
        )
        .unwrap();
    assert!(at_250.is_empty());
}

#[test]
fn versioned_remove_in_txn_deletes_the_version() {
    let (e, _d) = open_temp();
    put(&e, "c", 1, 100, b"v1");
    assert_eq!(
        e.versioned_get_current(1, 1, "c", &key(1))
            .unwrap()
            .as_deref(),
        Some(b"v1" as &[u8])
    );

    let txn = e.db.begin_write().unwrap();
    e.versioned_remove_in_txn(&txn, 1, 1, "c", &key(1), 100)
        .unwrap();
    txn.commit().unwrap();

    assert!(
        e.versioned_get_current(1, 1, "c", &key(1))
            .unwrap()
            .is_none()
    );
    assert!(
        e.versioned_get_as_of(1, 1, "c", &key(1), Some(100), None)
            .unwrap()
            .is_none()
    );
}

#[test]
fn latest_sys_from_reads_the_newest_version_live_or_not() {
    let (e, _d) = open_temp();
    assert_eq!(
        e.versioned_latest_sys_from(1, 1, "c", &key(1)).unwrap(),
        None
    );
    put(&e, "c", 1, 100, b"v1");
    put(&e, "c", 1, 300, b"v2");
    assert_eq!(
        e.versioned_latest_sys_from(1, 1, "c", &key(1)).unwrap(),
        Some(300)
    );
    e.versioned_tombstone(1, 1, "c", &key(1), 400).unwrap();
    assert_eq!(
        e.versioned_latest_sys_from(1, 1, "c", &key(1)).unwrap(),
        Some(400)
    );
    assert_eq!(
        e.versioned_latest_sys_from(1, 1, "c", &key(2)).unwrap(),
        None
    );
}

#[test]
fn versioned_remove_in_txn_on_missing_key_is_ok() {
    let (e, _d) = open_temp();
    let txn = e.db.begin_write().unwrap();
    let r = e.versioned_remove_in_txn(&txn, 1, 1, "c", &key(999), 999);
    assert!(r.is_ok());
    txn.commit().unwrap();
}
#[test]
fn latest_version_in_writer_includes_pending_put_delete_and_abort() {
    let (engine, _dir) = open_temp();
    put(&engine, "pending", 1, 10, b"committed");
    let txn = engine.begin_write().unwrap();
    assert_eq!(
        engine
            .versioned_latest_sys_from_in_txn(&txn, 1, 1, "pending", &key(1))
            .unwrap(),
        Some(10)
    );
    for sys_from in [20, 15] {
        engine
            .versioned_put_in_txn(
                &txn,
                VersionedPut {
                    database_id: 1,
                    tenant: 1,
                    coll: "pending",
                    doc_id: &key(1),
                    sys_from,
                    valid_from_ms: i64::MIN,
                    valid_until_ms: i64::MAX,
                    body: b"pending",
                },
            )
            .unwrap();
    }
    assert_eq!(
        engine
            .versioned_latest_sys_from_in_txn(&txn, 1, 1, "pending", &key(1))
            .unwrap(),
        Some(20)
    );
    engine
        .versioned_tombstone_in_txn(&txn, 1, 1, "pending", &key(1), 30)
        .unwrap();
    assert!(
        engine
            .versioned_get_current_in_txn(&txn, 1, 1, "pending", &key(1))
            .unwrap()
            .is_none()
    );
    assert_eq!(
        engine
            .versioned_latest_sys_from_in_txn(&txn, 1, 1, "pending", &key(1))
            .unwrap(),
        Some(30)
    );
    {
        let mut table = txn.open_table(DOCUMENTS_VERSIONED).unwrap();
        table
            .insert(
                versioned_doc_key(1, 1, "pending", &key(1), 40).as_str(),
                encode_value(TAG_GDPR_ERASED, 0, 0, &[]).as_slice(),
            )
            .unwrap();
    }
    assert_eq!(
        engine
            .versioned_latest_sys_from_in_txn(&txn, 1, 1, "pending", &key(1))
            .unwrap(),
        Some(40)
    );
    assert_eq!(
        engine
            .versioned_latest_sys_from(1, 1, "pending", &key(1))
            .unwrap(),
        Some(10)
    );
    drop(txn);
    let txn = engine.begin_write().unwrap();
    assert_eq!(
        engine
            .versioned_latest_sys_from_in_txn(&txn, 1, 1, "pending", &key(1))
            .unwrap(),
        Some(10)
    );
    assert!(
        engine
            .versioned_latest_sys_from_in_txn(&txn, 1, 1, "pending", &key(2))
            .unwrap()
            .is_none()
    );
}

/// The version that passes the byte budget ends the walk: no version after it
/// is read.
#[test]
fn a_budgeted_scan_stops_at_the_version_over_the_budget() {
    let (e, _d) = open_temp();
    for id in 1..=20 {
        put(&e, "c", id, 100, b"body");
    }
    let visited = std::cell::Cell::new(0usize);
    let scan = |budget_bytes: usize| {
        visited.set(0);
        e.versioned_scan_all_budgeted(
            VersionedScanParams {
                database_id: 1,
                tenant: 1,
                coll: "c",
                sys_cutoff: None,
                valid_at_ms: None,
                limit: 100,
            },
            budget_bytes,
            &|_: &StorageKey, _: &[u8]| {
                visited.set(visited.get() + 1);
                true
            },
            &crate::engine::sparse::scan_stop::never_stop,
        )
    };

    // Each version charges its 4 body bytes and 8 more.
    let refused = scan(30);
    assert!(
        matches!(
            refused,
            Err(crate::Error::DataPlane(
                crate::bridge::envelope::ErrorCode::ResourcesExhausted
            ))
        ),
        "{:?}",
        refused.map(|rows| rows.len())
    );
    assert_eq!(visited.get(), 3, "the third version passes 30 bytes");

    assert_eq!(scan(20 * 12).expect("fits the budget").len(), 20);
    assert_eq!(scan(0).expect("no budget").len(), 20);
}
