use super::*;
use tempfile::TempDir;

fn cat() -> (SystemCatalog, TempDir) {
    let tmp = TempDir::new().unwrap();
    let cat = SystemCatalog::open(&tmp.path().join("system.redb")).unwrap();
    (cat, tmp)
}

fn row(collection: &str, target: &str) -> StoredPendingHistoryCompaction {
    StoredPendingHistoryCompaction {
        database_id: 3,
        tenant_id: 7,
        collection: collection.to_string(),
        target_version_json: target.to_string(),
        last_error: String::new(),
        attempts: 0,
    }
}

#[test]
fn enqueue_then_load_roundtrip() {
    let (c, _t) = cat();
    c.enqueue_pending_history_compaction(&row("docs", "v1"))
        .unwrap();
    assert_eq!(
        c.load_pending_history_compactions().unwrap(),
        vec![row("docs", "v1")]
    );
}

#[test]
fn a_later_compaction_replaces_the_row() {
    let (c, _t) = cat();
    c.enqueue_pending_history_compaction(&row("docs", "v1"))
        .unwrap();
    c.enqueue_pending_history_compaction(&row("docs", "v2"))
        .unwrap();
    assert_eq!(
        c.load_pending_history_compactions().unwrap(),
        vec![row("docs", "v2")]
    );
}

#[test]
fn remove_takes_only_the_row_that_owes_the_target() {
    let (c, _t) = cat();
    c.enqueue_pending_history_compaction(&row("docs", "v2"))
        .unwrap();
    c.remove_pending_history_compaction(3, 7, "docs", "v1")
        .unwrap();
    assert_eq!(c.load_pending_history_compactions().unwrap().len(), 1);
    c.remove_pending_history_compaction(3, 7, "docs", "v2")
        .unwrap();
    assert!(c.load_pending_history_compactions().unwrap().is_empty());
    // Idempotent.
    c.remove_pending_history_compaction(3, 7, "docs", "v2")
        .unwrap();
}

#[test]
fn record_attempt_updates_in_place() {
    let (c, _t) = cat();
    c.enqueue_pending_history_compaction(&row("docs", "v1"))
        .unwrap();
    c.record_pending_history_compaction_attempt(3, 7, "docs", "v1", "core 0 refused")
        .unwrap();
    let rows = c.load_pending_history_compactions().unwrap();
    assert_eq!(rows[0].attempts, 1);
    assert_eq!(rows[0].last_error, "core 0 refused");
}
