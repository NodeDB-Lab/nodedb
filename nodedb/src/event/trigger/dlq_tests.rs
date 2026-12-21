use super::*;
use crate::event::action::{ActionContext, ActionId, ActionKey, ActionPayload};

/// One dead-lettered ROW trigger.
fn failed(collection: &str, row_id: &str, trigger: &str, lsn: u64) -> FailedAction {
    FailedAction {
        key: ActionKey {
            source_lsn: lsn,
            source_sequence: 1,
            source_vshard: 0,
            action: ActionId::TriggerRow {
                trigger_name: trigger.to_owned(),
            },
        },
        payload: ActionPayload::TriggerRow {
            operation: "INSERT".into(),
            new_fields: None,
            old_fields: None,
        },
        context: ActionContext {
            database_id: nodedb_types::DatabaseId::DEFAULT,
            tenant_id: 1,
            collection: collection.to_owned(),
            row_id: row_id.to_owned(),
            cascade_depth: 0,
        },
        attempts: 5,
        last_error: "timeout".into(),
    }
}

#[test]
fn dlq_enqueue_and_list() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();

    let id = dlq
        .enqueue(failed("orders", "order-1", "audit_trigger", 100))
        .unwrap();

    assert_eq!(dlq.len(), 1);
    let unresolved = dlq.list_unresolved();
    assert_eq!(unresolved.len(), 1);
    assert_eq!(unresolved[0].entry_id, id);
    assert_eq!(unresolved[0].owner(), "audit_trigger");
    assert_eq!(unresolved[0].collection(), "orders");
    assert_eq!(unresolved[0].retry_count(), 5);
}

/// A claim given back leaves the entry claimable, and a claim never
/// reaches redb: a crash before the retry queue holds the action leaves
/// the entry to requeue again.
#[test]
fn a_claim_given_back_or_lost_to_a_restart_leaves_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    let id = dlq
        .enqueue(failed("orders", "order-1", "audit", 100))
        .unwrap();

    dlq.claim_for_requeue(id).unwrap();
    assert!(dlq.list_unresolved().is_empty());
    dlq.release_claim(id);
    assert_eq!(dlq.list_unresolved().len(), 1);
    dlq.claim_for_requeue(id).unwrap();
    drop(dlq);

    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    assert_eq!(dlq.list_unresolved().len(), 1);
    dlq.claim_for_requeue(id).unwrap();
}

/// Eviction cannot take a claimed entry, so a refused submit always finds
/// its entry. It takes the oldest unclaimed entry instead.
#[test]
fn eviction_skips_a_claimed_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    dlq.max_entries = 2;
    let claimed = dlq.enqueue(failed("c", "1", "t", 1)).unwrap();
    let oldest_unclaimed = dlq.enqueue(failed("c", "2", "t", 2)).unwrap();
    dlq.claim_for_requeue(claimed).unwrap();

    let newest = dlq.enqueue(failed("c", "3", "t", 3)).unwrap();

    let held: Vec<u64> = dlq.list().map(|e| e.entry_id).collect();
    assert_eq!(held, vec![claimed, newest]);
    assert!(!held.contains(&oldest_unclaimed));
    dlq.release_claim(claimed);
    assert_eq!(dlq.list_unresolved().len(), 2);
    drop(dlq);
    let dlq = TriggerDlq::open(dir.path()).unwrap();
    let held: Vec<u64> = dlq.list().map(|e| e.entry_id).collect();
    assert_eq!(held, vec![claimed, newest], "the same set in redb");
}

/// Only settling resolves the entry, and the resolve survives a restart.
#[test]
fn a_settled_claim_resolves_the_entry() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    let id = dlq.enqueue(failed("c", "1", "t", 1)).unwrap();
    dlq.claim_for_requeue(id).unwrap();

    dlq.settle_claims(&[id]).unwrap();

    assert!(!dlq.is_claimed(id));
    assert!(matches!(
        dlq.claim_for_requeue(id).unwrap_err(),
        RequeueTakeError::AlreadyResolved { .. }
    ));
    drop(dlq);
    let dlq = TriggerDlq::open(dir.path()).unwrap();
    assert!(dlq.list_unresolved().is_empty());
}

#[test]
fn dlq_resolve() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    let id = dlq
        .enqueue(failed("orders", "order-1", "audit", 100))
        .unwrap();

    assert!(dlq.resolve(id).unwrap());
    assert!(dlq.list_unresolved().is_empty());
    assert!(!dlq.resolve(999).unwrap());
}

#[test]
fn a_resolve_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut dlq = TriggerDlq::open(dir.path()).unwrap();
        let id = dlq
            .enqueue(failed("orders", "order-1", "audit", 100))
            .unwrap();
        assert!(dlq.resolve(id).unwrap());
    }
    let dlq = TriggerDlq::open(dir.path()).unwrap();
    assert!(dlq.list_unresolved().is_empty());
}

#[test]
fn eviction_is_persisted_with_the_new_entry() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut dlq = TriggerDlq::open(dir.path()).unwrap();
        dlq.max_entries = 2;
        for i in 0u64..4 {
            dlq.enqueue(failed("c", &format!("r-{i}"), "t", i)).unwrap();
        }
    }
    let dlq = TriggerDlq::open(dir.path()).unwrap();
    let rows: Vec<&str> = dlq
        .list()
        .map(|e| e.action.context.row_id.as_str())
        .collect();
    assert_eq!(rows, vec!["r-2", "r-3"]);
    assert_eq!(dlq.next_entry_id, 5);
}

#[test]
fn dlq_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut dlq = TriggerDlq::open(dir.path()).unwrap();
        dlq.enqueue(failed("orders", "o-1", "t1", 100)).unwrap();
    }
    let dlq = TriggerDlq::open(dir.path()).unwrap();
    assert_eq!(dlq.len(), 1);
    assert_eq!(dlq.list_unresolved()[0].owner(), "t1");
}

#[test]
fn dlq_evicts_oldest_at_capacity() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    dlq.max_entries = 3;

    for i in 0u64..5 {
        dlq.enqueue(failed("c", &format!("r-{i}"), "t", i)).unwrap();
    }
    assert_eq!(dlq.len(), 3);
    assert_eq!(dlq.entries.front().unwrap().action.context.row_id, "r-2");
}

#[test]
fn an_entry_can_be_claimed_for_another_attempt() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    let id = dlq
        .enqueue(failed("orders", "order-1", "audit", 100))
        .unwrap();

    let action = dlq.claim_for_requeue(id).expect("claim");
    assert_eq!(action.owner(), "audit");
    assert!(
        dlq.list_unresolved().is_empty(),
        "a claimed entry is not offered for a second requeue"
    );
}

#[test]
fn an_entry_cannot_be_claimed_twice() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    let id = dlq
        .enqueue(failed("orders", "order-1", "audit", 100))
        .unwrap();
    dlq.claim_for_requeue(id).expect("first claim");
    assert!(matches!(
        dlq.claim_for_requeue(id).unwrap_err(),
        RequeueTakeError::AlreadyClaimed { entry_id } if entry_id == id
    ));
}

#[test]
fn an_unknown_entry_reports_not_found() {
    let dir = tempfile::tempdir().unwrap();
    let mut dlq = TriggerDlq::open(dir.path()).unwrap();
    assert!(matches!(
        dlq.claim_for_requeue(99).unwrap_err(),
        RequeueTakeError::NotFound { entry_id: 99 }
    ));
}

#[test]
fn a_settled_claim_survives_reopen() {
    let dir = tempfile::tempdir().unwrap();
    {
        let mut dlq = TriggerDlq::open(dir.path()).unwrap();
        let id = dlq
            .enqueue(failed("orders", "order-1", "audit", 100))
            .unwrap();
        dlq.claim_for_requeue(id).expect("claim");
        dlq.settle_claims(&[id]).expect("settle");
    }
    let dlq = TriggerDlq::open(dir.path()).unwrap();
    assert!(
        dlq.list_unresolved().is_empty(),
        "a restart must not offer already-requeued work again"
    );
    assert_eq!(dlq.len(), 1, "the record itself is kept for history");
}
