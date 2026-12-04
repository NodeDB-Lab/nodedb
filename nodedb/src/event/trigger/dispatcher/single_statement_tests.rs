// SPDX-License-Identifier: BUSL-1.1

//! Statement-granularity filtering tests for single-event trigger dispatch.

use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity,
    TriggerSecurity, TriggerTiming,
};
use crate::control::trigger::DmlEvent;
use crate::event::action::{ActionId, ActionRetryQueue};
use crate::event::types::{EventSource, WriteOp};
use crate::types::DatabaseId;

use super::{dispatch_event_triggers, dispatch_triggers, statement_scope};

#[test]
fn statement_scope_matches_only_triggerable_dml_events() {
    let db = DatabaseId::DEFAULT;
    let base = crate::event::test_utils::write_event_in(db, "orders");
    let scope = statement_scope(&base).expect("User Insert has statement scope");
    assert_eq!(scope.collection, "orders");
    assert_eq!(scope.event, DmlEvent::Insert);
    assert_eq!(scope.mode, TriggerExecutionMode::Async);

    let mut deferred = base.clone();
    deferred.source = EventSource::Deferred;
    assert_eq!(
        statement_scope(&deferred).expect("Deferred has scope").mode,
        TriggerExecutionMode::Deferred
    );

    let mut trigger = base.clone();
    trigger.source = EventSource::Trigger;
    assert!(statement_scope(&trigger).is_none());

    let mut heartbeat = base;
    heartbeat.op = WriteOp::Heartbeat;
    assert!(statement_scope(&heartbeat).is_none());
}

#[tokio::test]
async fn row_path_fires_only_row_triggers_while_statement_fires_once() {
    let dir = tempfile::tempdir().expect("create single dispatch test dir");
    let (_wal, _watermarks, state, _dlq, _cdc) = crate::event::test_utils::event_test_deps(&dir);
    let mk = |name: &str, granularity: TriggerGranularity, msg: &str| StoredTrigger {
        tenant_id: 1,
        database_id: DatabaseId::DEFAULT,
        name: name.into(),
        collection: "orders".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity,
        when_condition: None,
        body_sql: format!("BEGIN RAISE EXCEPTION '{msg}'; END"),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::Async,
        security: TriggerSecurity::Definer,
        batch_mode: TriggerBatchMode::default(),
        owner: "nodedb".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    state
        .trigger_registry
        .register(mk("row_t", TriggerGranularity::Row, "row"));
    state
        .trigger_registry
        .register(mk("stmt_t", TriggerGranularity::Statement, "stmt"));

    let event = crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");

    let mut both = ActionRetryQueue::in_memory();
    dispatch_triggers(&event, &state, &mut both).await;
    let actions: Vec<ActionId> = both
        .take_all()
        .into_iter()
        .map(|failed| failed.key.action)
        .collect();
    assert_eq!(
        actions,
        vec![
            ActionId::TriggerRow {
                trigger_name: "row_t".into(),
            },
            ActionId::TriggerStatement {
                trigger_name: "stmt_t".into(),
            },
        ]
    );

    let mut row_only = ActionRetryQueue::in_memory();
    dispatch_event_triggers(&event, &state, &mut row_only, false).await;
    let row_actions: Vec<ActionId> = row_only
        .take_all()
        .into_iter()
        .map(|failed| failed.key.action)
        .collect();
    assert_eq!(
        row_actions,
        vec![ActionId::TriggerRow {
            trigger_name: "row_t".into(),
        }]
    );
}
