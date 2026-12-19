// SPDX-License-Identifier: BUSL-1.1

//! DLQ replay helper shared by push DDL and HTTP admin handlers.

use nodedb_types::DatabaseId;

use crate::control::state::SharedState;
use crate::event::push::now_unix_ms;

use crate::control::server::shared::ddl::result::DdlError;

pub(crate) fn replay_dlq_entries(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    limit: usize,
) -> Result<u64, DdlError> {
    let Some(queues) = state.push_queues.get() else {
        return Ok(0);
    };
    let claimed = queues
        .dlq
        .lock()
        .map_err(|_| DdlError::internal("push dlq lock poisoned"))?
        .claim_unresolved(database_id.as_u64(), tenant_id, limit);
    let now_ms = now_unix_ms();
    let mut replayed = 0u64;
    for mut entry in claimed {
        let entry_id = entry.entry_id;
        entry.next_attempt_at_ms = now_ms;
        entry.resolved = false;
        let enqueued = queues
            .retry_queue
            .lock()
            .map_err(|_| DdlError::internal("push retry queue lock poisoned"))?
            .enqueue(entry);
        match enqueued {
            Ok(_) => {
                let mut dlq = queues
                    .dlq
                    .lock()
                    .map_err(|_| DdlError::internal("push dlq lock poisoned"))?;
                if let Err(e) = dlq.resolve(entry_id) {
                    dlq.release_claim(entry_id);
                    return Err(DdlError::internal(format!("resolve push dlq entry: {e}")));
                }
                replayed = replayed.saturating_add(1);
            }
            Err(e) => {
                if let Ok(mut dlq) = queues.dlq.lock() {
                    dlq.release_claim(entry_id);
                }
                return Err(DdlError::internal(format!("re-enqueue push retry: {e}")));
            }
        }
    }
    Ok(replayed)
}
