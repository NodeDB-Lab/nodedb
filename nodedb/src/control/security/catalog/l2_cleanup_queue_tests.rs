use super::*;
use tempfile::TempDir;

const DB: u64 = 0;

fn cat() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&tmp.path().join("system.redb")).unwrap();
    (cat, tmp)
}

fn entry(tenant: u64, name: &str, lsn: u64, bytes: u64) -> StoredL2CleanupEntry {
    StoredL2CleanupEntry {
        database_id: DB,
        tenant_id: tenant,
        name: name.to_string(),
        purge_lsn: lsn,
        enqueued_at_ns: 100,
        bytes_pending: bytes,
        last_error: String::new(),
        attempts: 0,
    }
}

#[test]
fn enqueue_then_load_roundtrip() {
    let (c, _t) = cat();
    c.enqueue_l2_cleanup(&entry(1, "events", 500, 2_000))
        .unwrap();
    c.enqueue_l2_cleanup(&entry(2, "logs", 600, 10_000))
        .unwrap();
    let mut all = c.load_l2_cleanup_queue().unwrap();
    all.sort_by_key(|e| (e.tenant_id, e.name.clone()));
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].tenant_id, 1);
    assert_eq!(all[0].bytes_pending, 2_000);
    assert_eq!(all[1].name, "logs");
    assert_eq!(all[1].purge_lsn, 600);
}

#[test]
fn enqueue_is_idempotent_per_database_scoped_key() {
    let (c, _t) = cat();
    c.enqueue_l2_cleanup(&entry(1, "events", 500, 2_000))
        .unwrap();
    c.enqueue_l2_cleanup(&entry(1, "events", 700, 9_000))
        .unwrap();
    let mut other_database = entry(1, "events", 800, 4_000);
    other_database.database_id = 1;
    c.enqueue_l2_cleanup(&other_database).unwrap();
    let all = c.load_l2_cleanup_queue().unwrap();
    assert_eq!(all.len(), 2);
    let default_entry = all.iter().find(|entry| entry.database_id == DB).unwrap();
    assert_eq!(default_entry.purge_lsn, 700);
    assert_eq!(default_entry.bytes_pending, 9_000);
    let other_entry = all.iter().find(|entry| entry.database_id == 1).unwrap();
    assert_eq!(other_entry.purge_lsn, 800);
}

#[test]
fn record_attempt_updates_in_place() {
    let (c, _t) = cat();
    c.enqueue_l2_cleanup(&entry(1, "events", 500, 2_000))
        .unwrap();
    c.record_l2_cleanup_attempt(DB, 1, "events", "s3: 503")
        .unwrap();
    c.record_l2_cleanup_attempt(DB, 1, "events", "s3: 503")
        .unwrap();
    let all = c.load_l2_cleanup_queue().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].attempts, 2);
    assert_eq!(all[0].last_error, "s3: 503");
}

#[test]
fn record_attempt_on_missing_is_noop() {
    let (c, _t) = cat();
    c.record_l2_cleanup_attempt(DB, 1, "missing", "err")
        .unwrap();
    assert_eq!(c.load_l2_cleanup_queue().unwrap().len(), 0);
}

#[test]
fn remove_drops_entry() {
    let (c, _t) = cat();
    c.enqueue_l2_cleanup(&entry(1, "events", 500, 0)).unwrap();
    c.remove_l2_cleanup(DB, 1, "events").unwrap();
    assert_eq!(c.load_l2_cleanup_queue().unwrap().len(), 0);
    // Idempotent.
    c.remove_l2_cleanup(DB, 1, "events").unwrap();
}
