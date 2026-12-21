use nodedb_crdt::constraint::ConstraintSet;
use nodedb_crdt::{
    CompensationHint, Constraint, ConstraintKind, DeadLetterQueue, EnqueueDeadLetterArgs,
};

use super::*;
use crate::types::TenantId;

fn stored_entry(source_lsn: u64) -> DeadLetter {
    let mut dlq = DeadLetterQueue::new(1);
    let id = dlq
        .enqueue(EnqueueDeadLetterArgs {
            peer_id: 1,
            user_id: 0,
            tenant_id: 3,
            delta: b"delta".to_vec(),
            constraint: &Constraint {
                name: "email_unique".into(),
                collection: "users".into(),
                field: "email".into(),
                kind: ConstraintKind::Unique,
            },
            reason: "duplicate".into(),
            hint: CompensationHint::ManualIntervention {
                reason: "duplicate".into(),
            },
        })
        .expect("enqueue");
    dlq.bind_source(id, source_lsn).cloned().expect("bound")
}

/// A stored entry the full queue refuses fails the restore: the engine
/// is not installed missing an entry storage holds.
#[test]
fn a_stored_entry_the_full_queue_refuses_fails_the_restore() {
    let mut engine =
        TenantCrdtEngine::new(TenantId::new(3), 0, ConstraintSet::new()).expect("engine");
    engine.fill_dead_letter_queue_for_test();
    match engine.restore_dead_letters(vec![stored_entry(5)]) {
        Err(crate::Error::Crdt(nodedb_crdt::CrdtError::DlqFull { .. })) => {}
        other => panic!("expected DlqFull, got {other:?}"),
    }
    assert!(!engine.dead_letter_recorded(5));
}

#[test]
fn a_restored_entry_is_recorded_and_a_discarded_one_is_not() {
    let mut engine =
        TenantCrdtEngine::new(TenantId::new(3), 0, ConstraintSet::new()).expect("engine");
    let entry = stored_entry(5);
    let id = entry.id;
    engine.restore_dead_letters(vec![entry]).expect("restore");
    assert!(engine.dead_letter_recorded(5));
    engine.discard_dead_letter(id);
    assert!(!engine.dead_letter_recorded(5));
}
