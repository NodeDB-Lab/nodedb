// SPDX-License-Identifier: BUSL-1.1

//! Single-event trigger dispatch: one `WriteEvent` → matching AFTER triggers.
//!
//! For each incoming `WriteEvent` with a triggerable source, this path:
//! 1. Deserializes `new_value` / `old_value` from MessagePack to
//!    `HashMap<String, nodedb_types::Value>`
//! 2. Fires every matching AFTER trigger through `control::trigger::fire`
//! 3. Queues one retry record per trigger that failed
//!
//! Every matching trigger fires even when one of them fails. These triggers
//! share no transaction, so a failure carries no reason to cancel the rest,
//! and a retry re-runs only the trigger named on its record — a sibling
//! skipped here would never run at all.

use std::sync::Arc;

use tracing::trace;

use crate::control::planner::procedural::executor::core::CrossShardOrigin;
use crate::control::security::catalog::trigger_types::TriggerExecutionMode;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::control::trigger::TriggerScope;
use crate::control::trigger::fire;
use crate::control::trigger::fire_common::{FireErrorPolicy, FireReport};
use crate::control::trigger::fire_statement::{FireAfterStatementParams, fire_after_statement};
use crate::control::trigger::row_identity::inject_row_identity;
use crate::event::action::ActionRetryQueue;
use crate::event::types::{EventSource, WriteEvent, WriteOp, deserialize_event_payload};
use crate::types::TenantId;

use super::enqueue::{ActionSource, record_row_failures, record_statement_failures};
use super::identity::trigger_identity;

/// Statement-granularity firing scope extracted from a single [`WriteEvent`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::event::trigger) struct StatementScope<'a> {
    pub database_id: crate::types::DatabaseId,
    pub tenant_id: TenantId,
    pub collection: &'a str,
    pub event: crate::control::trigger::DmlEvent,
    pub mode: TriggerExecutionMode,
}

/// Execution mode and bare catalog collection for a triggerable `WriteEvent`.
fn trigger_target(event: &WriteEvent) -> Option<(TriggerExecutionMode, &str)> {
    let mode = match event.source {
        EventSource::User | EventSource::ImplicitClient => TriggerExecutionMode::Async,
        EventSource::Deferred => TriggerExecutionMode::Deferred,
        EventSource::Trigger
        | EventSource::RaftFollower
        | EventSource::CrdtSync
        | EventSource::Restore
        | EventSource::InternalSink => return None,
    };
    let collection =
        event.routed_collection(crate::event::unrouted::UnroutedConsumer::TriggerDispatcher)?;
    Some((mode, collection))
}

/// Return the statement-trigger scope of `event`, or `None` when the event
/// does not drive statement triggers.
pub(in crate::event::trigger) fn statement_scope(event: &WriteEvent) -> Option<StatementScope<'_>> {
    let (mode, collection) = trigger_target(event)?;
    let dml_event = dml_event_of(&event.op)?;
    Some(StatementScope {
        database_id: event.database_id,
        tenant_id: event.tenant_id,
        collection,
        event: dml_event,
        mode,
    })
}

/// Dispatch a `WriteEvent` to matching AFTER triggers.
///
/// Fires only for `EventSource::User` / `Deferred`. Trigger and replicated
/// writes are skipped to prevent cascades. Restored rows are skipped because
/// their triggers fired at original write time. Trigger failures never
/// propagate to the caller. They are queued for retry and, once out of
/// attempts, routed to the DLQ.
pub async fn dispatch_triggers(
    event: &WriteEvent,
    state: &Arc<SharedState>,
    queue: &mut ActionRetryQueue,
) {
    dispatch_event_triggers(event, state, queue, true).await;
}

/// Trigger execution modes dispatched for `source`.
///
/// Explicit transaction commits emit writes under `EventSource::Deferred`, so
/// default (`Async`) triggers must fire alongside `Deferred` triggers on commit
/// without double-firing or re-firing `Sync` triggers (which already ran in-block).
fn dispatch_modes(source: EventSource) -> &'static [TriggerExecutionMode] {
    match source {
        EventSource::User | EventSource::ImplicitClient => &[TriggerExecutionMode::Async],
        EventSource::Deferred => &[TriggerExecutionMode::Async, TriggerExecutionMode::Deferred],
        EventSource::Trigger
        | EventSource::RaftFollower
        | EventSource::CrdtSync
        | EventSource::Restore
        | EventSource::InternalSink => &[],
    }
}

/// Dispatch a `WriteEvent` to matching AFTER ROW triggers, and to AFTER
/// STATEMENT triggers when `fire_statement` is true.
pub(in crate::event::trigger) async fn dispatch_event_triggers(
    event: &WriteEvent,
    state: &Arc<SharedState>,
    queue: &mut ActionRetryQueue,
    fire_statement: bool,
) {
    let Some((_, collection)) = trigger_target(event) else {
        if !matches!(
            event.source,
            EventSource::User | EventSource::ImplicitClient | EventSource::Deferred
        ) {
            trace!(
                source = %event.source,
                collection = %event.collection,
                "skipping trigger dispatch for non-triggerable event source"
            );
        }
        return;
    };
    let modes = dispatch_modes(event.source);

    let identity = trigger_identity(event.tenant_id);
    let op_str = event.op.to_string();
    let source = ActionSource {
        database_id: event.database_id,
        tenant_id: event.tenant_id.as_u64(),
        collection,
        row_id: event.row_id.as_str(),
        operation: &op_str,
        source_lsn: event.lsn.as_u64(),
        source_sequence: event.sequence,
        source_vshard: event.vshard_id.as_u32(),
        cascade_depth: 0,
    };

    // Bulk events are only created during WAL replay and always carry
    // `new_value: None` / `old_value: None` — they are aggregate metadata (a
    // count of affected rows), not per-row payloads. The Data Plane ring
    // buffer emits an individual Insert/Delete event per row, so ROW triggers
    // fire on those. A bulk event still represents one complete statement, so
    // STATEMENT triggers do fire on it.
    let is_bulk = matches!(
        event.op,
        WriteOp::BulkInsert { .. } | WriteOp::BulkDelete { .. }
    );

    // A row image that does not decode refuses the ROW pass: firing with a
    // missing NEW or OLD row would skip every trigger without a trace.
    let fields = if is_bulk {
        None
    } else {
        match event_row_fields(event) {
            Ok(fields) => Some(fields),
            Err(error) => {
                record_row_failures(
                    &source,
                    FireReport::from_precondition(error),
                    None,
                    None,
                    queue,
                );
                None
            }
        }
    };
    if let Some((new_fields, old_fields)) = &fields {
        for &mode in modes {
            let report = fire_for_operation(FireForOperationParams {
                operation: &op_str,
                state,
                identity: &identity,
                database_id: event.database_id,
                tenant_id: event.tenant_id,
                collection,
                new_fields: new_fields.as_ref(),
                old_fields: old_fields.as_ref(),
                cascade_depth: 0,
                mode_filter: Some(mode),
                cross_shard_origin: Some(CrossShardOrigin {
                    source_lsn: event.lsn.as_u64(),
                    source_sequence: event.sequence,
                    source_vshard: event.vshard_id.as_u32(),
                    source_collection: event.collection.to_string(),
                }),
                on_error: FireErrorPolicy::Continue,
                only_trigger: None,
            })
            .await;
            record_row_failures(
                &source,
                report,
                new_fields.as_ref(),
                old_fields.as_ref(),
                queue,
            );
        }
    }

    if !fire_statement {
        return;
    }

    // STATEMENT triggers are a separate action from the ROW triggers of the
    // same write, so they fire whether or not a ROW trigger failed.
    let Some(dml_event) = dml_event_of(&event.op) else {
        return;
    };
    for &mode in modes {
        let report = fire_after_statement(FireAfterStatementParams {
            state,
            identity: &identity,
            scope: TriggerScope {
                database_id: event.database_id,
                tenant_id: event.tenant_id,
            },
            collection,
            event: dml_event,
            cascade_depth: 0,
            mode_filter: Some(mode),
            cross_shard_origin: Some(CrossShardOrigin {
                source_lsn: event.lsn.as_u64(),
                source_sequence: event.sequence,
                source_vshard: event.vshard_id.as_u32(),
                source_collection: event.collection.to_string(),
            }),
            on_error: FireErrorPolicy::Continue,
            only_trigger: None,
            joined: None,
        })
        .await;
        record_statement_failures(&source, report, queue);
    }
}

/// The NEW and OLD row fields of `event`, with the row identity injected.
///
/// Every engine emits its row images as the decoded row map a read returns.
/// A KV row is the `{key, value}` row the Data Plane shapes at emission.
fn event_row_fields(event: &WriteEvent) -> crate::Result<(RowFields, RowFields)> {
    let row_id = event.row_id.as_str();
    Ok((
        row_fields(event.new_value.as_deref(), row_id)?,
        row_fields(event.old_value.as_deref(), row_id)?,
    ))
}

type RowFields = Option<std::collections::HashMap<String, nodedb_types::Value>>;

/// One row image as fields. `None` when the event carries no image. An image
/// that is not a row map is an error.
fn row_fields(payload: Option<&[u8]>, row_id: &str) -> crate::Result<RowFields> {
    let Some(payload) = payload else {
        return Ok(None);
    };
    let map = deserialize_event_payload(payload).ok_or_else(|| crate::Error::Internal {
        detail: format!("trigger dispatch: the row image of '{row_id}' is not a row map"),
    })?;
    let mut fields: std::collections::HashMap<String, nodedb_types::Value> = map
        .into_iter()
        .map(|(k, v)| (k, nodedb_types::Value::from(v)))
        .collect();
    inject_row_identity(&mut fields, row_id);
    Ok(Some(fields))
}

/// The statement-level DML event a write op represents, if any.
fn dml_event_of(op: &WriteOp) -> Option<crate::control::trigger::DmlEvent> {
    match op {
        WriteOp::Insert | WriteOp::BulkInsert { .. } => {
            Some(crate::control::trigger::DmlEvent::Insert)
        }
        WriteOp::Update => Some(crate::control::trigger::DmlEvent::Update),
        WriteOp::Delete | WriteOp::BulkDelete { .. } => {
            Some(crate::control::trigger::DmlEvent::Delete)
        }
        _ => None,
    }
}

/// Parameters for [`fire_for_operation`].
pub(super) struct FireForOperationParams<'a> {
    /// DML operation string (`"INSERT"` / `"UPDATE"` / `"DELETE"`).
    pub operation: &'a str,
    /// Shared server state (trigger registry, block cache).
    pub state: &'a Arc<SharedState>,
    /// Effective identity used to fire the trigger.
    pub identity: &'a AuthenticatedIdentity,
    /// Database scope for trigger lookup and execution.
    pub database_id: crate::types::DatabaseId,
    /// Tenant scope for trigger lookup and execution.
    pub tenant_id: TenantId,
    /// Target collection name.
    pub collection: &'a str,
    /// NEW row fields, when the operation carries a NEW row.
    pub new_fields: Option<&'a std::collections::HashMap<String, nodedb_types::Value>>,
    /// OLD row fields, when the operation carries an OLD row.
    pub old_fields: Option<&'a std::collections::HashMap<String, nodedb_types::Value>>,
    /// Current cascade depth, for infinite-loop protection.
    pub cascade_depth: u32,
    /// Restricts firing to a single execution mode; `None` fires all modes.
    pub mode_filter: Option<TriggerExecutionMode>,
    /// Source-write context, so a trigger body writing to a remote-homed
    /// collection is dispatched to the owning node instead of the local core.
    pub cross_shard_origin: Option<CrossShardOrigin>,
    /// What a failing trigger does to the triggers queued behind it.
    pub on_error: FireErrorPolicy,
    /// Restricts firing to the one named trigger; `None` fires every match.
    pub only_trigger: Option<&'a str>,
}

/// Shared trigger fire logic: routes to the correct `fire_after_*` function.
///
/// Used by both initial dispatch (from a `WriteEvent`) and retry (from a
/// queued action).
pub(super) async fn fire_for_operation(params: FireForOperationParams<'_>) -> FireReport {
    let FireForOperationParams {
        operation,
        state,
        identity,
        database_id,
        tenant_id,
        collection,
        new_fields,
        old_fields,
        cascade_depth,
        mode_filter,
        cross_shard_origin,
        on_error,
        only_trigger,
    } = params;

    match operation {
        "INSERT" => match new_fields {
            Some(new) => {
                fire::fire_after_insert(fire::FireAfterInsertParams {
                    state,
                    identity,
                    database_id,
                    tenant_id,
                    collection,
                    new_fields: new,
                    cascade_depth,
                    mode_filter,
                    cross_shard_origin,
                    on_error,
                    only_trigger,
                    joined: None,
                })
                .await
            }
            None => FireReport::default(),
        },
        "UPDATE" => match (old_fields, new_fields) {
            (Some(old), Some(new)) => {
                fire::fire_after_update(fire::FireAfterUpdateParams {
                    state,
                    identity,
                    database_id,
                    tenant_id,
                    collection,
                    old_fields: old,
                    new_fields: new,
                    cascade_depth,
                    mode_filter,
                    cross_shard_origin,
                    on_error,
                    only_trigger,
                    joined: None,
                })
                .await
            }
            _ => FireReport::default(),
        },
        "DELETE" => match old_fields {
            Some(old) => {
                fire::fire_after_delete(fire::FireAfterDeleteParams {
                    state,
                    identity,
                    database_id,
                    tenant_id,
                    collection,
                    old_fields: old,
                    cascade_depth,
                    mode_filter,
                    cross_shard_origin,
                    on_error,
                    only_trigger,
                    joined: None,
                })
                .await
            }
            None => FireReport::default(),
        },
        _ => FireReport::default(),
    }
}

#[cfg(test)]
mod tests {
    use crate::event::types::deserialize_event_payload;

    #[test]
    fn deserialize_json_payload() {
        let json = serde_json::json!({"id": 1, "name": "test"});
        let bytes = serde_json::to_vec(&json).unwrap();
        let map = deserialize_event_payload(&bytes).unwrap();
        assert_eq!(map.get("id").unwrap(), &serde_json::json!(1));
        assert_eq!(map.get("name").unwrap(), &serde_json::json!("test"));
    }

    #[test]
    fn deserialize_msgpack_payload() {
        let json = serde_json::json!({"status": "active", "count": 42});
        let bytes = nodedb_types::json_to_msgpack(&json).unwrap();
        let map = deserialize_event_payload(&bytes).unwrap();
        assert_eq!(map.get("status").unwrap(), &serde_json::json!("active"));
    }

    #[test]
    fn deserialize_non_object_returns_none() {
        let bytes = serde_json::to_vec(&serde_json::json!([1, 2, 3])).unwrap();
        assert!(deserialize_event_payload(&bytes).is_none());
    }

    #[test]
    fn a_shaped_kv_row_binds_its_key_and_value() {
        let row = nodedb_query::msgpack_scan::kv_row_msgpack("a", b"x").expect("row");
        let fields = super::row_fields(Some(&row), "a")
            .expect("a KV row decodes")
            .expect("an image is present");
        assert_eq!(
            fields.get("key"),
            Some(&nodedb_types::Value::String("a".into()))
        );
        assert_eq!(
            fields.get("value"),
            Some(&nodedb_types::Value::String("x".into()))
        );
    }

    #[test]
    fn a_document_image_that_is_not_a_map_is_an_error() {
        assert!(super::row_fields(Some(b"x"), "a").is_err());
        assert!(super::row_fields(None, "a").expect("no image").is_none());
    }

    #[tokio::test]
    async fn deferred_source_fires_async_and_deferred_modes_without_sync() {
        use crate::control::security::catalog::trigger_types::{
            StoredTrigger, TriggerBatchMode, TriggerEvents, TriggerExecutionMode,
            TriggerGranularity, TriggerSecurity, TriggerTiming,
        };
        use crate::event::action::{ActionId, ActionRetryQueue};
        use crate::event::types::EventSource;
        use crate::types::DatabaseId;

        let dir = tempfile::tempdir().expect("create trigger test dir");
        let (_wal, _watermarks, state, _dlq, _cdc) =
            crate::event::test_utils::event_test_deps(&dir);
        let mk = |name: &str, mode: TriggerExecutionMode| StoredTrigger {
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
            granularity: TriggerGranularity::Row,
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
        };
        state
            .trigger_registry
            .register(mk("t_sync", TriggerExecutionMode::Sync));
        state
            .trigger_registry
            .register(mk("t_async", TriggerExecutionMode::Async));
        state
            .trigger_registry
            .register(mk("t_deferred", TriggerExecutionMode::Deferred));

        let mut event = crate::event::test_utils::write_event_in(DatabaseId::DEFAULT, "orders");
        event.source = EventSource::Deferred;

        let mut queue = ActionRetryQueue::in_memory();
        super::dispatch_event_triggers(&event, &state, &mut queue, false).await;
        let fired: Vec<String> = queue
            .take_all()
            .into_iter()
            .filter_map(|item| match item.key.action {
                ActionId::TriggerRow { trigger_name } => Some(trigger_name),
                _ => None,
            })
            .collect();
        assert_eq!(
            fired,
            vec!["t_async".to_string(), "t_deferred".to_string()],
            "Deferred events must fire both Async and Deferred triggers once, never Sync"
        );
    }
}

#[cfg(test)]
#[path = "single_statement_tests.rs"]
mod statement_tests;
