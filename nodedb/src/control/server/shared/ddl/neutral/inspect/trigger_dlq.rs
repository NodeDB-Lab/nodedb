// SPDX-License-Identifier: BUSL-1.1

//! Operator access to the trigger dead-letter queue: SHOW TRIGGER DLQ and
//! REQUEUE TRIGGER DLQ <entry_id>.
//!
//! An action reaches the DLQ after it has spent its retries. What failed it —
//! a dropped collection, an offline shard, a constraint since relaxed — is
//! fixed outside the database, so putting the action back is an operator
//! decision and needs an operator-facing surface. Without one the DLQ is
//! write-only and the work in it is unreachable.

use serde_json::{Map, Value as JsonValue};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::{ColumnSpec, DdlColType, ShapedRows};
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::support::ddl_err;

/// Rows a `SHOW TRIGGER DLQ` returns when nothing is listed.
/// Columns of `SHOW TRIGGER DLQ`.
pub(crate) const TRIGGER_DLQ_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("entry_id", DdlColType::Int8),
    ColumnSpec::new("tenant_id", DdlColType::Int8),
    ColumnSpec::new("collection", DdlColType::Text),
    ColumnSpec::new("row_id", DdlColType::Text),
    ColumnSpec::new("owner", DdlColType::Text),
    ColumnSpec::new("error", DdlColType::Text),
    ColumnSpec::new("retry_count", DdlColType::Int8),
];

/// SHOW TRIGGER DLQ [LIMIT <n>] — list dead-lettered actions.
///
/// Scoped to the caller's tenant unless the caller is a superuser, so an
/// error string from another tenant's trigger is never disclosed.
pub fn show_trigger_dlq(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    limit: usize,
) -> Result<Vec<DdlResult>, DdlError> {
    let Some(dlq) = state.trigger_dlq.get() else {
        return Err(ddl_err(
            "55000",
            "the event plane is not running on this node, so it has no trigger DLQ",
        ));
    };
    let dlq = dlq.lock().unwrap_or_else(|poison| poison.into_inner());

    let visible =
        |tenant_id: u64| identity.is_superuser || tenant_id == identity.tenant_id.as_u64();
    let mut rows: Vec<Map<String, JsonValue>> = Vec::new();
    for entry in dlq
        .list()
        .filter(|e| !e.resolved && !dlq.is_claimed(e.entry_id) && visible(e.tenant_id()))
    {
        let mut row = Map::new();
        row.insert("entry_id".into(), JsonValue::from(entry.entry_id));
        row.insert("tenant_id".into(), JsonValue::from(entry.tenant_id()));
        row.insert("collection".into(), JsonValue::from(entry.collection()));
        row.insert(
            "row_id".into(),
            JsonValue::from(entry.action.context.row_id.clone()),
        );
        row.insert("owner".into(), JsonValue::from(entry.owner()));
        row.insert("error".into(), JsonValue::from(entry.error()));
        row.insert("retry_count".into(), JsonValue::from(entry.retry_count()));
        rows.push(row);
        if rows.len() >= limit {
            break;
        }
    }

    Ok(vec![DdlResult::Rows(ShapedRows::from_json_rows(
        ColumnSpec::names(TRIGGER_DLQ_COLUMNS),
        ColumnSpec::types(TRIGGER_DLQ_COLUMNS),
        rows,
    ))])
}

/// REQUEUE TRIGGER DLQ <entry_id> — hand one dead-lettered action back to the
/// Event Plane for another attempt.
///
/// Delivery is at-least-once. The entry stays in the DLQ, claimed and safe from
/// eviction, until the action's consumer durably holds it in the retry queue.
/// The claim stops a second requeue while the first is in flight. An inbox that
/// refuses the action gives the claim back, so the entry is listed again. A
/// crash before the entry resolves leaves it to requeue again, which can run
/// the action twice and cannot lose it.
pub fn requeue_trigger_dlq(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    entry_id: u64,
) -> Result<Vec<DdlResult>, DdlError> {
    if !identity.is_superuser
        && !identity.has_role(&crate::control::security::identity::Role::TenantAdmin)
    {
        return Err(ddl_err(
            "42501",
            "permission denied: only superuser or tenant_admin can requeue trigger dead letters",
        ));
    }
    let Some(dlq) = state.trigger_dlq.get() else {
        return Err(ddl_err(
            "55000",
            "the event plane is not running on this node, so it has no trigger DLQ",
        ));
    };
    let Some(inbox) = state.action_requeue.get() else {
        return Err(ddl_err(
            "55000",
            "the event plane is not running on this node, so there is nothing to requeue onto",
        ));
    };

    let owner_tenant = dlq
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .list()
        .find(|e| e.entry_id == entry_id)
        .map(|e| e.tenant_id());
    match owner_tenant {
        Some(tenant_id) if !identity.is_superuser && tenant_id != identity.tenant_id.as_u64() => {
            // Report exactly as an absent entry: whether another tenant
            // holds this id is not this caller's to learn.
            return Err(ddl_err("42704", format!("no dead-letter entry {entry_id}")));
        }
        // The DLQ mutex is released here, so the audit sync never holds it.
        // A failed record leaves the entry unresolved.
        Some(_) => super::super::audit_intent::record_action_intent(
            state,
            identity,
            Some(identity.tenant_id),
            &format!("REQUEUE TRIGGER DLQ {entry_id}"),
        )?,
        // The take below reports the absent entry.
        None => {}
    }

    // Claim under the lock, then release it before touching the inbox — the
    // consumer collecting requeued work must never wait on the DLQ mutex.
    let action = dlq
        .lock()
        .unwrap_or_else(|poison| poison.into_inner())
        .claim_for_requeue(entry_id)
        .map_err(|e| ddl_err(requeue_take_sqlstate(&e), e.to_string()))?;

    let owner = action.owner().to_owned();
    let core_id = match inbox.submit(action, entry_id) {
        Ok(core_id) => core_id,
        Err(refused) => {
            // The claim held the entry, so eviction left it to give back.
            dlq.lock()
                .unwrap_or_else(|poison| poison.into_inner())
                .release_claim(entry_id);
            return Err(ddl_err("55000", refused.to_string()));
        }
    };

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(identity.tenant_id),
        "trigger_dlq_requeue",
        &format!("dead-letter entry {entry_id} ({owner}) requeued onto core {core_id}"),
    );

    Ok(vec![DdlResult::Status {
        command: format!("REQUEUE TRIGGER DLQ {entry_id} ({owner})"),
        rows_affected: Some(1),
    }])
}

/// Map a take refusal onto the SQLSTATE it reports as.
fn requeue_take_sqlstate(error: &crate::event::trigger::RequeueTakeError) -> &'static str {
    use crate::event::trigger::RequeueTakeError as E;
    match error {
        // No such object.
        E::NotFound { .. } => "42704",
        // The object exists but is not in a state this action accepts.
        E::AlreadyResolved { .. } | E::AlreadyClaimed { .. } => "55000",
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::event::action::{
        ActionContext, ActionId, ActionKey, ActionPayload, ActionRequeueInbox, FailedAction,
    };
    use crate::event::trigger::TriggerDlq;
    use crate::types::TenantId;
    use crate::wal::WalManager;
    use nodedb_types::DatabaseId;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("create test directory");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("construct shared state");
        (state, dir)
    }

    fn regular(tenant_id: u64, role: Role) -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_regular(
            100,
            "user",
            TenantId::new(tenant_id),
            AuthMethod::Trust,
            vec![role],
            None,
            DatabaseSet::All,
        )
    }

    fn superuser() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            1,
            "nodedb",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn failed_for_tenant(tenant_id: u64, row_id: &str) -> FailedAction {
        FailedAction {
            key: ActionKey {
                source_lsn: tenant_id,
                source_sequence: 1,
                source_vshard: 0,
                action: ActionId::TriggerRow {
                    trigger_name: format!("trig_{tenant_id}"),
                },
            },
            payload: ActionPayload::TriggerRow {
                operation: "INSERT".into(),
                new_fields: None,
                old_fields: None,
            },
            context: ActionContext {
                database_id: DatabaseId::DEFAULT,
                tenant_id,
                collection: "orders".into(),
                row_id: row_id.into(),
                cascade_depth: 0,
            },
            attempts: 3,
            last_error: format!("secret_err_tenant_{tenant_id}"),
        }
    }

    #[test]
    fn requeue_and_show_trigger_dlq_enforce_role_and_tenant_boundaries() {
        let (state, dir) = test_state();
        let rw1 = regular(1, Role::ReadWrite);
        let admin1 = regular(1, Role::TenantAdmin);
        let su = superuser();

        // Role check fires first (42501), before inspecting DLQ state.
        let rw_err = requeue_trigger_dlq(&state, &rw1, 1).expect_err("readwrite refused");
        assert_eq!(rw_err.sqlstate, "42501");

        let mut dlq = TriggerDlq::open(dir.path()).expect("open dlq");
        let id1 = dlq.enqueue(failed_for_tenant(1, "r1")).expect("enqueue t1");
        let id2 = dlq.enqueue(failed_for_tenant(2, "r2")).expect("enqueue t2");
        let _ = state.trigger_dlq.set(Arc::new(Mutex::new(dlq)));
        let _ = state
            .action_requeue
            .set(Arc::new(ActionRequeueInbox::for_cores(1)));

        // Still 42501 for regular user even when DLQ is running.
        assert_eq!(
            requeue_trigger_dlq(&state, &rw1, id1)
                .expect_err("rw refused")
                .sqlstate,
            "42501"
        );

        // Tenant admin sees only tenant 1's DLQ row, never tenant 2's error string.
        let shown = show_trigger_dlq(&state, &admin1, 100).expect("show dlq");
        let DdlResult::Rows(rows) = &shown[0] else {
            panic!("expected rows");
        };
        assert_eq!(rows.rows.len(), 1);
        assert_eq!(rows.rows[0]["tenant_id"].as_i64(), Some(1));

        // Cross-tenant requeue is hidden as 42704 without claiming id2.
        let cross = requeue_trigger_dlq(&state, &admin1, id2).expect_err("cross-tenant hidden");
        assert_eq!(cross.sqlstate, "42704");
        assert!(
            !state
                .trigger_dlq
                .get()
                .expect("dlq")
                .lock()
                .expect("lock")
                .is_claimed(id2),
            "refused cross-tenant requeue must leave id2 unclaimed"
        );

        // Same-tenant requeue by tenant_admin succeeds; superuser sees & requeues id2.
        requeue_trigger_dlq(&state, &admin1, id1).expect("admin1 requeues id1");
        let shown_su = show_trigger_dlq(&state, &su, 100).expect("show su");
        let DdlResult::Rows(su_rows) = &shown_su[0] else {
            panic!("expected rows");
        };
        assert_eq!(su_rows.rows.len(), 1);
        assert_eq!(su_rows.rows[0]["tenant_id"].as_i64(), Some(2));
        requeue_trigger_dlq(&state, &su, id2).expect("su requeues id2");
    }
}
