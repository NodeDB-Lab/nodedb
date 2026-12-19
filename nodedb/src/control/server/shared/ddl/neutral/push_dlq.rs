// SPDX-License-Identifier: BUSL-1.1

//! DLQ replay helper shared by push DDL and HTTP admin handlers.

use nodedb_types::DatabaseId;

use crate::control::state::SharedState;
use crate::event::push::now_unix_ms;

use crate::control::server::shared::ddl::result::DdlError;

pub(crate) async fn replay_dlq_entries(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    limit: usize,
) -> Result<u64, DdlError> {
    let Some(queues) = state.push_queues.get().cloned() else {
        return Ok(0);
    };
    let db_u64 = database_id.as_u64();
    tokio::task::spawn_blocking(move || {
        let claimed = queues
            .dlq
            .lock()
            .map_err(|_| DdlError::internal("push dlq lock poisoned"))?
            .claim_unresolved(db_u64, tenant_id, limit);
        if claimed.is_empty() {
            return Ok(0);
        }
        let release_all = |ids: &[u64]| {
            if let Ok(mut dlq) = queues.dlq.lock() {
                for &id in ids {
                    dlq.release_claim(id);
                }
            }
        };
        let claimed_ids: Vec<u64> = claimed.iter().map(|e| e.entry_id).collect();
        let now_ms = now_unix_ms();
        let to_enqueue: Vec<_> = claimed
            .into_iter()
            .map(|mut entry| {
                entry.attempts = 0;
                entry.next_attempt_at_ms = now_ms;
                entry.resolved = false;
                entry
            })
            .collect();
        let inserted_ids = match queues.retry_queue.lock() {
            Ok(mut rq) => match rq.enqueue_batch(to_enqueue) {
                Ok(ids) => ids,
                Err(e) => {
                    release_all(&claimed_ids);
                    return Err(DdlError::internal(format!("re-enqueue push retry: {e}")));
                }
            },
            Err(_) => {
                release_all(&claimed_ids);
                return Err(DdlError::internal("push retry queue lock poisoned"));
            }
        };
        let rollback_retry = || -> Result<(), DdlError> {
            let mut rq = queues
                .retry_queue
                .lock()
                .map_err(|_| DdlError::internal("push retry queue lock poisoned"))?;
            rq.remove_batch(&inserted_ids)
                .map_err(|e| DdlError::internal(e.to_string()))
        };
        let resolve_res = match queues.dlq.lock() {
            Ok(mut dlq) => dlq.resolve_batch(&claimed_ids),
            Err(_) => {
                match rollback_retry() {
                    Ok(()) => release_all(&claimed_ids),
                    Err(rb_err) => {
                        tracing::error!(
                            error = %rb_err.message,
                            ?claimed_ids,
                            ?inserted_ids,
                            "failed to roll back re-enqueued push retries after dlq lock poison; keeping claims held"
                        );
                    }
                }
                return Err(DdlError::internal("push dlq lock poisoned"));
            }
        };
        match resolve_res {
            Ok(count) => Ok(count as u64),
            Err(e) => {
                match rollback_retry() {
                    Ok(()) => release_all(&claimed_ids),
                    Err(rb_err) => {
                        tracing::error!(
                            error = %rb_err.message,
                            resolve_error = %e,
                            ?claimed_ids,
                            ?inserted_ids,
                            "failed to roll back re-enqueued push retries after dlq resolve failure; keeping claims held"
                        );
                    }
                }
                Err(DdlError::internal(format!("resolve push dlq entry: {e}")))
            }
        }
    })
    .await
    .map_err(|e| DdlError::internal(format!("push dlq replay task failed: {e}")))?
}

pub(crate) async fn show_deliveries(
    state: &SharedState,
    identity: &crate::control::security::identity::AuthenticatedIdentity,
    sql: &str,
    database_id: DatabaseId,
) -> Result<Vec<crate::control::server::shared::ddl::result::DdlResult>, DdlError> {
    use nodedb_types::Value;
    use serde_json::Value as JsonValue;

    use crate::control::server::response_shape::types::DdlColType;
    use crate::control::server::shared::ddl::neutral::push_parse::parse_show_push_deliveries;
    use crate::event::push::{PUSH_DELIVERIES_COLLECTION, eq_scan_filter};

    super::push::require_superuser(state, identity, "SHOW PUSH DELIVERIES")?;
    let cmd = parse_show_push_deliveries(sql)?;

    let filters: Vec<_> = cmd
        .status
        .as_deref()
        .map(|s| {
            vec![eq_scan_filter(
                "status",
                Value::String(s.to_ascii_lowercase()),
            )]
        })
        .unwrap_or_default();
    const COLS: &[(&str, DdlColType)] = &[
        ("outbox_id", DdlColType::Text),
        ("target_key", DdlColType::Text),
        ("user_id", DdlColType::Text),
        ("platform", DdlColType::Text),
        ("status", DdlColType::Text),
        ("fcm_message_id", DdlColType::Text),
        ("error_code", DdlColType::Text),
        ("attempts", DdlColType::Int8),
        ("updated_at", DdlColType::Text),
    ];
    let filter_status = cmd.status.as_deref();
    let rows = super::push::scan_matching_rows(
        state,
        database_id,
        identity,
        PUSH_DELIVERIES_COLLECTION,
        &filters,
        cmd.offset,
        cmd.limit,
        |obj| {
            let Value::Object(m) = obj else {
                return None;
            };
            let status = super::push::value_str(&m, "status").unwrap_or_default();
            if filter_status.is_some_and(|f| !status.eq_ignore_ascii_case(f)) {
                return None;
            }
            let attempts = super::push::value_str(&m, "attempts")
                .and_then(|s| s.parse::<i64>().ok())
                .unwrap_or(0);
            Some(vec![
                JsonValue::String(super::push::value_str(&m, "outbox_id").unwrap_or_default()),
                JsonValue::String(super::push::value_str(&m, "target_key").unwrap_or_default()),
                super::push::opt_str(&m, "user_id"),
                super::push::opt_str(&m, "platform"),
                JsonValue::String(status),
                super::push::opt_str(&m, "fcm_message_id"),
                super::push::opt_str(&m, "error_code"),
                JsonValue::Number(attempts.into()),
                JsonValue::String(super::push::value_str(&m, "updated_at_ms").unwrap_or_default()),
            ])
        },
    )
    .await?;
    Ok(vec![super::push::shaped_rows(COLS, rows)])
}
