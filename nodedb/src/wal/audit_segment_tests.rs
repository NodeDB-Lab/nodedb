use super::*;

#[test]
fn append_and_recover() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let audit_dir = dir.path().join("audit.wal");

    let segment = AuditWalSegment::open(&audit_dir, false).expect("open audit WAL");

    // Append two entries.
    let lsn1 = segment
        .append_durable(b"audit-entry-1", 100)
        .expect("append entry 1");
    let lsn2 = segment
        .append_durable(b"audit-entry-2", 200)
        .expect("append entry 2");
    assert!(lsn2 > lsn1);

    // Recover.
    let recovered = segment.recover().expect("recover audit WAL");
    assert_eq!(recovered.len(), 2);
    assert_eq!(recovered[0].0, 100); // data_lsn
    assert_eq!(recovered[0].1, b"audit-entry-1");
    assert_eq!(recovered[1].0, 200);
    assert_eq!(recovered[1].1, b"audit-entry-2");
}

/// An append runs inside the fsync window of a sync, with the lock free.
#[test]
fn an_append_completes_during_a_sync() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let segment = AuditWalSegment::open(&dir.path().join("audit.wal"), false).expect("open");
    let first = segment.append(b"first", 1).expect("append first");
    let late = std::sync::Mutex::new(None);

    segment
        .sync_through_with(first, || {
            // A held mutex would deadlock this call on this thread.
            let lsn = segment.append(b"late", 2).expect("append during the sync");
            *late.lock().expect("late") = Some(lsn);
        })
        .expect("sync");

    let late = late.lock().expect("late").expect("the hook ran");
    assert!(late > first);
    assert_eq!(
        segment.group.synced(),
        first,
        "the sync claims only its own LSNs"
    );
    segment.sync_through(late).expect("sync the late record");
    assert_eq!(segment.group.synced(), late);
    assert_eq!(segment.recover().expect("recover").len(), 2);
}

/// A segment sealed between the flush and the fsync still leaves every record durable.
#[test]
fn a_roll_during_a_sync_keeps_its_records() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let segment = AuditWalSegment::open(&dir.path().join("audit.wal"), false).expect("open");
    let first = segment.append(b"first", 1).expect("append first");

    segment
        .sync_through_with(first, || {
            segment.append(b"late", 2).expect("append during the sync");
            segment
                .wal
                .lock()
                .expect("wal lock")
                .seal_active_segment()
                .expect("roll during the sync");
        })
        .expect("sync");
    let after = segment.append(b"after", 3).expect("append after the roll");
    segment.sync_through(after).expect("sync after the roll");

    let segments = segment.wal.lock().expect("wal lock").list_segments();
    assert_eq!(segments.expect("segments").len(), 2);
    let datas: Vec<u64> = segment
        .recover()
        .expect("recover")
        .iter()
        .map(|(data_lsn, _)| *data_lsn)
        .collect();
    assert_eq!(datas, vec![1, 2, 3]);
}

#[test]
fn a_scan_visits_records_in_order_and_can_stop() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let segment = AuditWalSegment::open(&dir.path().join("audit.wal"), false).expect("open");
    for i in 1..=3u64 {
        segment.append_durable(b"entry", i).expect("append");
    }
    let mut seen = Vec::new();
    segment
        .scan(|data_lsn, bytes| {
            assert_eq!(bytes, b"entry");
            seen.push(data_lsn);
            Ok(if seen.len() == 2 {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            })
        })
        .expect("scan");
    assert_eq!(seen, vec![1, 2]);
}

#[test]
fn empty_recovery() {
    let dir = tempfile::tempdir().expect("create temp dir");
    let audit_dir = dir.path().join("audit.wal");

    let segment = AuditWalSegment::open(&audit_dir, false).expect("open audit WAL");
    let recovered = segment.recover().expect("recover empty audit WAL");
    assert!(recovered.is_empty());
}

/// A damaged audit WAL and an unused segment of an interrupted roll need
/// different actions. The wrong one loses audit entries.
#[test]
fn an_audit_wal_that_does_not_open_names_the_action_for_its_cause() {
    use nodedb_wal::WalError;

    let text = |error| open_error(Path::new("/data/audit.wal"), error).to_string();

    let damaged = text(WalError::MidFileCorruption {
        path: "/data/audit.wal/1".into(),
        offset: 10,
        resync_offset: 20,
        resync_lsn: 3,
    });
    assert!(damaged.contains("Restore this directory"), "{damaged}");

    let unused = text(WalError::SegmentOverlapsPrevious {
        path: "/data/audit.wal/2".into(),
        first_lsn: 2,
        previous_path: "/data/audit.wal/1".into(),
        previous_last_lsn: 5,
    });
    assert!(unused.contains("remove it, and restart"), "{unused}");
    assert!(!unused.contains("backup"), "{unused}");

    for error in [
        WalError::UnsupportedVersion {
            version: 9,
            supported: 1,
        },
        WalError::UnknownRequiredRecordType {
            record_type: 999,
            lsn: 3,
        },
    ] {
        let newer = text(error);
        assert!(
            newer.contains("Start the NodeDB version that wrote it"),
            "{newer}"
        );
    }
}
