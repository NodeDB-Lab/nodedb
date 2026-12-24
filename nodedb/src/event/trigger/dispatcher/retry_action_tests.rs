// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::control::security::catalog::trigger_types::{
    StoredTrigger, TriggerBatchMode, TriggerEvents, TriggerGranularity, TriggerSecurity,
    TriggerTiming,
};
use crate::event::trigger::dispatcher::dispatch_triggers;
use crate::event::types::EventSource;
use crate::types::DatabaseId;

fn failing_trigger(
    name: &str,
    granularity: TriggerGranularity,
    mode: TriggerExecutionMode,
) -> StoredTrigger {
    StoredTrigger {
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
        body_sql: format!("BEGIN RAISE EXCEPTION '{name}'; END"),
        priority: 0,
        enabled: true,
        execution_mode: mode,
        security: TriggerSecurity::Definer,
        batch_mode: TriggerBatchMode::default(),
        owner: "nodedb".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

/// A queued body that fails again stays queued, in every mode that queues.
/// Mutation: filter the retry on ASYNC. The DEFERRED body then matches no
/// trigger, runs nothing, and leaves the queue as done.
#[tokio::test]
async fn a_body_that_fails_its_retry_stays_queued_in_each_mode() {
    let dir = tempfile::tempdir().expect("create retry test dir");
    let (_wal, _watermarks, state, _dlq, _cdc) = crate::event::test_utils::event_test_deps(&dir);
    for (name, granularity, mode) in [
        (
            "row_async",
            TriggerGranularity::Row,
            TriggerExecutionMode::Async,
        ),
        (
            "row_deferred",
            TriggerGranularity::Row,
            TriggerExecutionMode::Deferred,
        ),
        (
            "stmt_async",
            TriggerGranularity::Statement,
            TriggerExecutionMode::Async,
        ),
        (
            "stmt_deferred",
            TriggerGranularity::Statement,
            TriggerExecutionMode::Deferred,
        ),
    ] {
        state
            .trigger_registry
            .register(failing_trigger(name, granularity, mode));
    }
    let mut event = crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");
    event.source = EventSource::Deferred;
    let mut failed = ActionRetryQueue::in_memory();
    dispatch_triggers(&event, &state, &mut failed).await;
    let failed = failed.take_all();
    assert_eq!(failed.len(), 4, "each body fails once");

    for action in failed {
        let mut again = ActionRetryQueue::in_memory();
        retry_action(&action, &state, &mut again).await;
        let owed: Vec<(String, u32)> = again
            .take_all()
            .iter()
            .map(|owed| (owed.owner().to_string(), owed.attempts))
            .collect();
        assert_eq!(owed, [(action.owner().to_string(), 2)]);
    }
}
