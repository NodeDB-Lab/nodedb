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
mod tests {
    use super::*;
    use std::sync::Arc;

    use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

    use crate::control::lease::QueryLeaseScope;
    use crate::control::server::shared::session::state::PendingOffsetCommit;
    use crate::types::{DatabaseId, TenantId, VShardId};

    fn task() -> PhysicalTask {
        PhysicalTask {
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(1),
            plan: PhysicalPlan::Meta(MetaOp::WalAppend {
                payload: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    #[test]
    fn savepoint_rollback_truncates_aligned_lease_holders() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6010".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");

        let scope = Arc::new(QueryLeaseScope::empty());
        assert!(store.buffer_write(addr, task()));
        assert!(store.attach_tx_lease_scope_since(addr, 0, Arc::clone(&scope)));
        store.create_savepoint(addr, "sp".into(), 1, 0);
        assert!(store.buffer_write(addr, task()));
        assert!(store.attach_tx_lease_scope_since(addr, 1, Arc::clone(&scope)));

        store
            .rollback_to_savepoint(addr, "sp")
            .expect("rollback to savepoint");
        store.read_session(addr, |session| {
            assert_eq!(session.tx_buffer.len(), 1);
            assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
            assert!(session.tx_lease_scopes[0].is_some());
        });
    }

    #[test]
    fn rollback_to_savepoint_discards_deferred_offsets_after_the_mark() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6013".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");

        let before = PendingOffsetCommit {
            database_id: DatabaseId::DEFAULT,
            tenant_id: 1,
            stream: "orders".into(),
            group: "analytics".into(),
            partition_id: 0,
            offset: crate::event::cdc::CdcOffset::new(10, 1),
        };
        assert!(store.defer_offset_commit(addr, before));
        store.create_savepoint(addr, "sp".into(), 1, 0);
        assert!(store.defer_offset_commit(
            addr,
            PendingOffsetCommit {
                database_id: DatabaseId::DEFAULT,
                tenant_id: 1,
                stream: "orders".into(),
                group: "analytics".into(),
                partition_id: 0,
                offset: crate::event::cdc::CdcOffset::new(20, 1),
            },
        ));

        store
            .rollback_to_savepoint(addr, "sp")
            .expect("rollback to savepoint");
        let pending = store.take_pending_offsets(addr);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].offset, crate::event::cdc::CdcOffset::new(10, 1));
    }

    #[test]
    fn rollback_to_savepoint_leaves_an_aborted_block_usable() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6014".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");
        store.create_savepoint(addr, "sp".into(), 1, 0);
        store.fail_transaction(addr);
        assert_eq!(store.transaction_state(addr), TransactionState::Failed);

        store
            .rollback_to_savepoint(addr, "sp")
            .expect("rollback to savepoint");
        assert_eq!(store.transaction_state(addr), TransactionState::InBlock);
    }

    /// An unknown name is `3B001`. A missing session is `25P01`.
    #[test]
    fn savepoint_stack_refusals_carry_their_transaction_codes() {
        use nodedb_types::error::ErrorCode;

        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6015".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");
        for error in [
            store.release_savepoint(addr, "missing").map(|_| ()),
            store.rollback_to_savepoint(addr, "missing").map(|_| ()),
        ] {
            let public = crate::error_classify::classify(&error.expect_err("unknown savepoint"));
            assert_eq!(public.code(), ErrorCode::INVALID_SAVEPOINT_SPECIFICATION);
        }

        let gone: std::net::SocketAddr = "127.0.0.1:6016".parse().expect("address");
        for error in [
            store.release_savepoint(gone, "sp").map(|_| ()),
            store.rollback_to_savepoint(gone, "sp").map(|_| ()),
        ] {
            let public = crate::error_classify::classify(&error.expect_err("no session"));
            assert_eq!(public.code(), ErrorCode::NO_ACTIVE_SQL_TRANSACTION);
        }
    }

    #[test]
    fn rollback_to_savepoint_truncates_dp_staged_markers_and_lease_holds() {
        use super::super::super::state::DpStagedMarker;

        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6017".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");

        let scope_before = Arc::new(QueryLeaseScope::empty());
        let scope_after = Arc::new(QueryLeaseScope::empty());
        assert!(store.record_dp_staged(
            addr,
            DpStagedMarker {
                vshard_id: VShardId::new(1),
                database_id: DatabaseId::DEFAULT,
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "before"),
                incarnation_kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
                sum_targets: Vec::new(),
                adds_storage: true,
                lease_scope: Some(Arc::clone(&scope_before)),
            },
        ));
        store.create_savepoint(addr, "sp".into(), 1, 0);
        assert!(store.record_dp_staged(
            addr,
            DpStagedMarker {
                vshard_id: VShardId::new(2),
                database_id: DatabaseId::DEFAULT,
                collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "after"),
                incarnation_kind: nodedb_cluster::calvin::types::IncarnationKind::Collection,
                sum_targets: Vec::new(),
                adds_storage: false,
                lease_scope: Some(Arc::clone(&scope_after)),
            },
        ));
        assert_eq!(Arc::strong_count(&scope_after), 2);

        store
            .rollback_to_savepoint(addr, "sp")
            .expect("rollback to savepoint");
        let markers = store.dp_staged_markers(addr);
        assert_eq!(markers.len(), 1);
        assert_eq!(markers[0].vshard_id, VShardId::new(1));
        drop(markers);
        assert_eq!(Arc::strong_count(&scope_before), 2);
        assert_eq!(Arc::strong_count(&scope_after), 1);
    }

    #[test]
    fn rollback_to_savepoint_truncates_pending_notifies() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6018".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");

        store.buffer_notify(addr, DatabaseId::DEFAULT, "ch".into(), "before".into());
        store.create_savepoint(addr, "sp".into(), 1, 0);
        store.buffer_notify(addr, DatabaseId::DEFAULT, "ch".into(), "after".into());

        store
            .rollback_to_savepoint(addr, "sp")
            .expect("rollback to savepoint");
        store.read_session(addr, |session| {
            assert_eq!(
                session.pending_notifies,
                vec![(DatabaseId::DEFAULT, "ch".into(), "before".into())]
            );
        });
    }
}
