// SPDX-License-Identifier: BUSL-1.1

//! SAVEPOINT / RELEASE / ROLLBACK TO on an open transaction.

use nodedb_types::NodeDbError;

use super::super::connection::SessionId;
use super::super::state::{SavepointEntry, TransactionState};
use super::super::store::SessionStore;

/// What a ROLLBACK TO must rewind: the Data-Plane overlays to the positions
/// the cores recorded under `overlay_savepoint`, and the task-local DDL
/// buffer to its length.
pub struct SavepointRewind {
    pub overlay_savepoint: u64,
    pub ddl_buffer_len: usize,
}

impl SessionStore {
    /// Create a savepoint at the current tx_buffer position.
    ///
    /// `overlay_savepoint` is the id each core hosting a staged vShard records
    /// its overlay undo-journal lengths under (`MetaOp::MarkSavepoint`), so a
    /// later ROLLBACK TO rewinds every staging overlay to exactly this point.
    /// `ddl_buffer_len` is the task-local DDL
    /// buffer's length at savepoint time — `SessionStore` cannot read the
    /// task-local itself, so the caller (which runs inside the connection's
    /// task) supplies it.
    pub fn create_savepoint(
        &self,
        addr: impl Into<SessionId>,
        name: String,
        overlay_savepoint: u64,
        ddl_buffer_len: usize,
    ) {
        self.write_session(addr, |session| {
            let buffer_len = session.tx_buffer.len();
            let dp_staged_len = session.tx_dp_staged.len();
            let pending_offset_len = session.pending_offset_commits.len();
            let pending_inference_len = session.pending_field_inference.len();
            let pending_publish_len = session.pending_publishes.len();
            let pending_notify_len = session.pending_notifies.len();
            session.savepoints.push(SavepointEntry {
                name,
                buffer_len,
                dp_staged_len,
                pending_offset_len,
                pending_inference_len,
                ddl_buffer_len,
                pending_publish_len,
                pending_notify_len,
                overlay_savepoint,
            });
        });
    }

    /// Release a savepoint: destroy the named savepoint and every savepoint
    /// established after it, keeping their buffered/staged effects (PostgreSQL
    /// semantics). Returns `Err` (SQLSTATE 3B001) if the name does not exist,
    /// and `Err` (SQLSTATE 25P01) if the session is gone.
    pub fn release_savepoint(&self, addr: impl Into<SessionId>, name: &str) -> crate::Result<()> {
        self.write_session(addr, |session| {
            let pos = session
                .savepoints
                .iter()
                .rposition(|e| e.name == name)
                .ok_or_else(|| crate::Error::from(NodeDbError::unknown_savepoint(name)))?;
            session.savepoints.truncate(pos);
            Ok(())
        })
        .unwrap_or_else(|| {
            Err(
                NodeDbError::no_active_transaction(super::super::savepoint_ops::RELEASE_SAVEPOINT)
                    .into(),
            )
        })
    }

    /// Rollback to a savepoint: truncate tx_buffer to the saved position and
    /// return what the caller must rewind (see [`SavepointRewind`]).
    ///
    /// Returns `Err` (SQLSTATE 3B001) if the savepoint does not exist, as
    /// PostgreSQL does, and `Err` (SQLSTATE 25P01) if the session is gone.
    pub fn rollback_to_savepoint(
        &self,
        addr: impl Into<SessionId>,
        name: &str,
    ) -> crate::Result<SavepointRewind> {
        self.write_session(addr, |session| {
            let pos = session
                .savepoints
                .iter()
                .rposition(|e| e.name == name)
                .ok_or_else(|| crate::Error::from(NodeDbError::unknown_savepoint(name)))?;
            let buffer_len = session.savepoints[pos].buffer_len;
            let dp_staged_len = session.savepoints[pos].dp_staged_len;
            let pending_offset_len = session.savepoints[pos].pending_offset_len;
            let pending_inference_len = session.savepoints[pos].pending_inference_len;
            let ddl_buffer_len = session.savepoints[pos].ddl_buffer_len;
            let pending_publish_len = session.savepoints[pos].pending_publish_len;
            let pending_notify_len = session.savepoints[pos].pending_notify_len;
            let overlay_savepoint = session.savepoints[pos].overlay_savepoint;
            if session.tx_buffer.len() != session.tx_lease_scopes.len() {
                return Err(crate::Error::Internal {
                    detail: "transaction lease scope holders are misaligned".into(),
                });
            }
            session.tx_buffer.truncate(buffer_len);
            session.tx_lease_scopes.truncate(buffer_len);
            session.tx_dp_staged.truncate(dp_staged_len);
            session.tx_check_values.clear();
            session.tx_body_tasks.retain(|index| *index < buffer_len);
            session
                .tx_ts_preview_rejected
                .retain(|index, _| *index < buffer_len);
            session.pending_offset_commits.truncate(pending_offset_len);
            session
                .pending_field_inference
                .truncate(pending_inference_len);
            session.pending_publishes.truncate(pending_publish_len);
            session.pending_notifies.truncate(pending_notify_len);
            debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
            session.savepoints.truncate(pos + 1);
            // ROLLBACK TO leaves an aborted block usable again, as in
            // PostgreSQL: the failed statement's work is discarded with the
            // rest of the rewound buffer.
            if session.tx_state == TransactionState::Failed {
                session.tx_state = TransactionState::InBlock;
            }
            Ok(SavepointRewind {
                overlay_savepoint,
                ddl_buffer_len,
            })
        })
        .unwrap_or_else(|| {
            Err(NodeDbError::no_active_transaction(
                super::super::savepoint_ops::ROLLBACK_TO_SAVEPOINT,
            )
            .into())
        })
    }
}

#[cfg(test)]
#[path = "savepoints_tests.rs"]
mod tests;
