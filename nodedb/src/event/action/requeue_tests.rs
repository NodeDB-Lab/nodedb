use super::super::record::{ActionContext, ActionId, ActionKey, ActionPayload};
use super::*;
use nodedb_types::DatabaseId;

fn action(vshard: u32, attempts: u32) -> FailedAction {
    FailedAction {
        key: ActionKey {
            source_lsn: 1,
            source_sequence: 1,
            source_vshard: vshard,
            action: ActionId::TriggerRow {
                trigger_name: "audit".into(),
            },
        },
        payload: ActionPayload::TriggerRow {
            operation: "INSERT".into(),
            new_fields: None,
            old_fields: None,
        },
        context: ActionContext {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            collection: "orders".into(),
            row_id: "r-1".into(),
            cascade_depth: 0,
        },
        attempts,
        last_error: "shard unavailable".into(),
    }
}

#[test]
fn an_action_lands_on_the_core_owning_its_vshard() {
    let inbox = ActionRequeueInbox::for_cores(4);
    assert_eq!(inbox.submit(action(6, 5), 11).expect("submit"), 2);
    assert!(inbox.take_for_core(0).is_empty());
    let taken = inbox.take_for_core(2);
    assert_eq!(taken.len(), 1);
    assert_eq!(
        taken[0].dlq_entry, 11,
        "the pickup names the entry to settle"
    );
}

#[test]
fn requeueing_restores_a_full_attempt_budget() {
    let inbox = ActionRequeueInbox::for_cores(1);
    inbox.submit(action(0, 5), 1).expect("submit");
    let taken = inbox.take_for_core(0);
    assert_eq!(
        taken[0].action.attempts, 0,
        "an operator requeue is a fresh decision, not a sixth attempt"
    );
}

#[test]
fn taking_an_inbox_empties_it() {
    let inbox = ActionRequeueInbox::for_cores(1);
    inbox.submit(action(0, 0), 1).expect("submit");
    assert_eq!(inbox.take_for_core(0).len(), 1);
    assert!(inbox.take_for_core(0).is_empty());
    assert_eq!(inbox.pending(), 0);
}

#[test]
fn a_node_with_no_consumers_refuses_the_requeue() {
    let inbox = ActionRequeueInbox::for_cores(0);
    assert_eq!(
        inbox.submit(action(0, 0), 1),
        Err(RequeueError::NoConsumers)
    );
}

#[test]
fn a_full_inbox_refuses_rather_than_growing() {
    let mut inbox = ActionRequeueInbox::for_cores(1);
    inbox.capacity_per_core = 2;
    inbox.submit(action(0, 0), 1).expect("first");
    inbox.submit(action(0, 0), 2).expect("second");
    assert!(matches!(
        inbox.submit(action(0, 0), 3),
        Err(RequeueError::InboxFull { core_id: 0, .. })
    ));
}

#[test]
fn a_core_reports_whether_it_has_work_waiting() {
    let inbox = ActionRequeueInbox::for_cores(2);
    assert!(!inbox.has_work_for(0));
    inbox.submit(action(0, 0), 1).expect("submit");
    assert!(inbox.has_work_for(0));
    assert!(!inbox.has_work_for(1));
    assert!(!inbox.has_work_for(9), "an unknown core never has work");
}

#[test]
fn an_unknown_core_yields_nothing() {
    let inbox = ActionRequeueInbox::for_cores(2);
    assert!(inbox.take_for_core(9).is_empty());
}
