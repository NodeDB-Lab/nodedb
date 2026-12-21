use super::*;
use tempfile::TempDir;

fn cat() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&tmp.path().join("system.redb")).unwrap();
    (cat, tmp)
}

fn entry(tenant: u64, name: &str, lsn: u64) -> StoredPendingReclaim {
    StoredPendingReclaim {
        database_id: 0,
        tenant_id: tenant,
        name: name.to_string(),
        purge_lsn: lsn,
        enqueued_at_ns: 100,
        last_error: String::new(),
        attempts: 0,
        target_hlc: None,
        cancelled_create: false,
    }
}

fn row_at(hlc: Hlc) -> StoredCollection {
    let mut row = StoredCollection::new(1, "events", "tester");
    row.modification_hlc = hlc;
    row
}

/// A purge owns only the row it was queued against.
#[test]
fn a_purge_owns_only_its_own_incarnation() {
    let mut purge = entry(1, "events", 500);
    purge.target_hlc = Some(Hlc::new(10, 0));
    assert!(purge.owns(None));
    assert!(purge.owns(Some(&row_at(Hlc::new(10, 0)))));
    assert!(!purge.owns(Some(&row_at(Hlc::new(20, 0)))));
}

/// A purge queued when no row existed owns no row that appears later.
#[test]
fn a_purge_of_an_absent_row_owns_no_later_row() {
    let purge = entry(1, "events", 500);
    assert!(purge.owns(None));
    assert!(!purge.owns(Some(&row_at(Hlc::new(20, 0)))));
}

/// A cancelled create committed no row, so every row is a later one.
#[test]
fn a_cancelled_create_owns_no_committed_row() {
    let mut cancel = entry(1, "events", 500);
    cancel.target_hlc = Some(Hlc::new(10, 0));
    cancel.cancelled_create = true;
    assert!(cancel.owns(None));
    assert!(!cancel.owns(Some(&row_at(Hlc::new(10, 0)))));
}

#[test]
fn enqueue_then_load_roundtrip() {
    let (c, _t) = cat();
    c.enqueue_pending_reclaim(&entry(1, "events", 500)).unwrap();
    c.enqueue_pending_reclaim(&entry(2, "logs", 600)).unwrap();
    let mut all = c.load_pending_reclaim_queue().unwrap();
    all.sort_by_key(|e| (e.tenant_id, e.name.clone()));
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].tenant_id, 1);
    assert_eq!(all[0].purge_lsn, 500);
    assert_eq!(all[1].name, "logs");
}

#[test]
fn same_collection_name_in_two_databases_has_distinct_entries() {
    let (c, _t) = cat();
    let default = entry(1, "events", 500);
    let mut other = entry(1, "events", 600);
    other.database_id = 9;
    c.enqueue_pending_reclaim(&default).unwrap();
    c.enqueue_pending_reclaim(&other).unwrap();
    let all = c.load_pending_reclaim_queue().unwrap();
    assert_eq!(all.len(), 2);
    assert!(all.iter().any(|entry| entry.database_id == 0));
    assert!(all.iter().any(|entry| entry.database_id == 9));
}

#[test]
fn enqueue_is_idempotent_per_key() {
    let (c, _t) = cat();
    c.enqueue_pending_reclaim(&entry(1, "events", 500)).unwrap();
    c.enqueue_pending_reclaim(&entry(1, "events", 700)).unwrap();
    let all = c.load_pending_reclaim_queue().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].purge_lsn, 700);
}

#[test]
fn record_attempt_updates_in_place() {
    let (c, _t) = cat();
    c.enqueue_pending_reclaim(&entry(1, "events", 500)).unwrap();
    c.record_pending_reclaim_attempt(0, 1, "events", "dp: timeout")
        .unwrap();
    c.record_pending_reclaim_attempt(0, 1, "events", "dp: timeout")
        .unwrap();
    let all = c.load_pending_reclaim_queue().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].attempts, 2);
    assert_eq!(all[0].last_error, "dp: timeout");
}

#[test]
fn record_attempt_on_missing_is_noop() {
    let (c, _t) = cat();
    c.record_pending_reclaim_attempt(0, 1, "missing", "err")
        .unwrap();
    assert_eq!(c.load_pending_reclaim_queue().unwrap().len(), 0);
}

#[test]
fn remove_drops_entry() {
    let (c, _t) = cat();
    c.enqueue_pending_reclaim(&entry(1, "events", 500)).unwrap();
    c.remove_pending_reclaim(0, 1, "events").unwrap();
    assert_eq!(c.load_pending_reclaim_queue().unwrap().len(), 0);
    // Idempotent.
    c.remove_pending_reclaim(0, 1, "events").unwrap();
}
