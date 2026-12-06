// SPDX-License-Identifier: BUSL-1.1

//! BEGIN / COMMIT / ROLLBACK and the transaction-state accessors.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use nodedb_physical::physical_task::PhysicalTask;

use crate::control::lease::QueryLeaseScope;
use crate::control::planner::calvin::node_delete_txn::TxnEdgeTruncate;
use crate::types::{TxnId, VShardId};

use super::super::connection::SessionId;
use super::super::state::TransactionState;
use super::super::store::SessionStore;

/// Drained on COMMIT: the transaction's buffered write tasks paired with the
/// descriptor lease scope each was planned under.
pub type CommitDrain = (Vec<PhysicalTask>, Vec<Option<Arc<QueryLeaseScope>>>);

/// Global monotonic counter minting `TxnId`s across all sessions on this
/// shard. Unique per shard for the lifetime of the process — sufficient
/// for keying the per-transaction staging overlay, which is scoped to a
/// single shard's in-memory state.
static NEXT_TXN_ID: AtomicU64 = AtomicU64::new(1);

impl SessionStore {
    /// Get transaction state for a connection.
    pub fn transaction_state(&self, addr: impl Into<SessionId>) -> TransactionState {
        self.read_session(addr, |s| s.tx_state)
            .unwrap_or(TransactionState::Idle)
    }

    /// BEGIN — enter a transaction block.
    ///
    /// The block's snapshot is taken at its first statement
    /// ([`super::super::txn_snapshot::ensure_txn_snapshot`]), so BEGIN takes
    /// none. An aborted block refuses BEGIN with SQLSTATE `25P02`.
    pub fn begin(&self, addr: impl Into<SessionId>) -> crate::Result<()> {
        self.begin_with_access(addr, None)
    }

    /// BEGIN — enter a transaction block with an optional explicit access mode.
    /// When `Idle -> InBlock`, applies `access` or inherits
    /// `default_transaction_read_only`. Nested `BEGIN` inside an open block
    /// keeps the active mode.
    pub fn begin_with_access(
        &self,
        addr: impl Into<SessionId>,
        access: Option<nodedb_sql::txn_control::AccessMode>,
    ) -> crate::Result<()> {
        self.write_session(addr, |session| match session.tx_state {
            TransactionState::Idle => {
                session.tx_state = TransactionState::InBlock;
                session.tx_snapshot = None;
                session.tx_read_set.clear();
                session.tx_reservation_vshards.clear();
                session.tx_reservation_owner = None;
                session.tx_id = Some(TxnId::new(NEXT_TXN_ID.fetch_add(1, Ordering::Relaxed)));
                session.tx_vshards.clear();
                session.tx_dp_staged.clear();
                session.apply_begin_access_mode(access);
                Ok(())
            }
            TransactionState::InBlock => {
                // PostgreSQL issues a WARNING here, not an error.
                Ok(())
            }
            TransactionState::Failed => {
                Err(nodedb_types::NodeDbError::transaction_aborted().into())
            }
        })
        .unwrap_or(Ok(()))
    }

    /// Whether the active transaction (or autocommit statement when
    /// `default_transaction_read_only = on`) is read-only.
    pub fn is_read_only_transaction(&self, addr: impl Into<SessionId>) -> bool {
        self.read_session(addr, |s| s.is_read_only_transaction())
            .unwrap_or(false)
    }

    /// Effective transaction access mode (`ReadOnly` vs `ReadWrite`) to propagate to
    /// the successor opened by `COMMIT AND CHAIN` or `ROLLBACK AND CHAIN`.
    ///
    /// Returns `None` outside a transaction block so callers reject `AND CHAIN`
    /// with `25P01`.
    pub fn chain_access_mode(
        &self,
        addr: impl Into<SessionId>,
    ) -> Option<nodedb_sql::txn_control::AccessMode> {
        self.read_session(addr, |session| {
            if session.tx_state == TransactionState::Idle {
                return None;
            }
            Some(if session.is_read_only_transaction() {
                nodedb_sql::txn_control::AccessMode::ReadOnly
            } else {
                nodedb_sql::txn_control::AccessMode::ReadWrite
            })
        })
        .flatten()
    }

    /// Set the current transaction's access mode directly (used by explicit
    /// ephemeral/stateless transaction setup).
    pub fn set_transaction_access_mode(
        &self,
        addr: impl Into<SessionId>,
        access: nodedb_sql::txn_control::AccessMode,
    ) {
        self.write_session(addr, |s| {
            s.set_current_txn_read_only(access == nodedb_sql::txn_control::AccessMode::ReadOnly);
        });
    }

    /// Apply `SET TRANSACTION READ ONLY|WRITE` (`is_session_characteristics = false`)
    /// or `SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY|WRITE` (`true`).
    ///
    /// Returns `false` when `SET TRANSACTION` ran outside a transaction block
    /// (a no-op in PostgreSQL), `true` otherwise.
    pub fn apply_transaction_read_only(
        &self,
        addr: impl Into<SessionId>,
        is_session_characteristics: bool,
        read_only: bool,
    ) -> bool {
        self.write_session(addr, |session| {
            if is_session_characteristics {
                session.set_session_read_only_default(read_only);
                true
            } else if session.tx_state == TransactionState::InBlock {
                session.set_current_txn_read_only(read_only);
                true
            } else {
                false
            }
        })
        .unwrap_or(false)
    }

    /// Whether the connection at `addr` is inside a transaction block. Mirrors
    /// the `tx_state == InBlock` gate the read-set recording uses internally, so
    /// the hot-key reservation seam can skip autocommit reads without duplicating
    /// the predicate.
    pub fn is_in_transaction_block(&self, addr: impl Into<SessionId>) -> bool {
        self.read_session(addr, |s| s.tx_state == TransactionState::InBlock)
            .unwrap_or(false)
    }

    /// What the session's transaction does with a TRUNCATE of an edge-bearing
    /// collection.
    pub fn tx_edge_truncate(&self, addr: impl Into<SessionId>) -> TxnEdgeTruncate {
        self.read_session(addr, |s| s.tx_edge_truncate)
            .unwrap_or(TxnEdgeTruncate::Refuse)
    }

    /// Let the session's transaction cut the edges of a TRUNCATE at commit.
    /// The caller proved the transaction reads nothing after the TRUNCATE.
    pub fn allow_tx_edge_truncate(&self, addr: impl Into<SessionId>) {
        self.write_session(addr, |s| {
            s.tx_edge_truncate = TxnEdgeTruncate::CutAtCommit;
        });
    }

    /// The snapshot the current transaction block reads at. `None` outside
    /// a block and before the block's first statement.
    pub fn tx_snapshot(
        &self,
        addr: impl Into<SessionId>,
    ) -> Option<super::super::txn_snapshot::TxnSnapshotCut> {
        self.read_session(addr, |s| s.tx_snapshot.as_ref().map(|held| held.cut))?
    }

    /// Install `cut` as the block's snapshot unless the block holds one, and
    /// return the snapshot the block reads at. `None` when the connection is
    /// not inside an open transaction block.
    ///
    /// `registration` keeps the cut in the node's active-snapshot registry
    /// for as long as the block holds it. A cut the block does not install
    /// drops its registration at once.
    pub fn install_tx_snapshot(
        &self,
        addr: impl Into<SessionId>,
        cut: super::super::txn_snapshot::TxnSnapshotCut,
        registration: Option<crate::control::read_cut::SnapshotGuard>,
    ) -> Option<super::super::txn_snapshot::TxnSnapshotCut> {
        self.write_session(addr, |session| {
            if session.tx_state != TransactionState::InBlock {
                return None;
            }
            let held = session
                .tx_snapshot
                .get_or_insert(super::super::txn_snapshot::HeldTxnSnapshot { cut, registration });
            Some(held.cut)
        })?
    }

    /// Current transaction's overlay id, for stamping a `StageWrite` task
    /// before it is dispatched. `None` outside a transaction block.
    pub fn tx_id(&self, addr: impl Into<SessionId>) -> Option<TxnId> {
        self.read_session(addr, |s| s.tx_id).flatten()
    }

    /// Snapshot the current transaction's overlay identity (id + the SET of
    /// vShards it has staged writes to) WITHOUT clearing it. Called before
    /// `rollback()` releases session state so the caller can dispatch
    /// `MetaOp::DropTxnOverlay` to EVERY vShard hosting a staging overlay, and by
    /// savepoint mark/rewind to fan the overlay meta-op over all staged vShards.
    /// The returned Vec is empty when no write has staged yet.
    pub fn txn_identity(&self, addr: impl Into<SessionId>) -> (Option<TxnId>, Vec<VShardId>) {
        self.read_session(addr, |s| (s.tx_id, s.tx_vshards.iter().copied().collect()))
            .unwrap_or((None, Vec::new()))
    }

    /// COMMIT — drain the write buffer and pending offset commits, return to idle.
    ///
    /// Returns buffered write tasks and their aligned descriptor-lease scope
    /// holders. The caller retains the holders until its durable batch has
    /// flushed, then releases them before any step that drains prior-version
    /// leases — a hold the committing session still owns can never drain.
    /// A connection with no session drains nothing.
    pub fn commit(&self, addr: impl Into<SessionId>) -> CommitDrain {
        self.write_session(addr, |session| {
            debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
            let buffer = std::mem::take(&mut session.tx_buffer);
            let mut lease_scopes = std::mem::take(&mut session.tx_lease_scopes);
            lease_scopes.extend(session.tx_dp_staged.drain(..).map(|m| m.lease_scope));
            session.tx_body_tasks.clear();
            session.tx_ts_preview_rejected.clear();
            session.tx_state = TransactionState::Idle;
            session.tx_snapshot = None;
            session.tx_id = None;
            session.tx_vshards.clear();
            session.tx_reservation_vshards.clear();
            session.tx_reservation_owner = None;
            session.savepoints.clear();
            session.clear_txn_access_mode();
            // Note: pending_sequence_reservations and pending_field_inference
            // are taken separately (take_pending_reservations /
            // take_pending_field_inference) so the caller can finalize them
            // against services this borrow has no access to.
            (buffer, lease_scopes)
        })
        .unwrap_or_default()
    }

    /// ROLLBACK — discard the write buffer and return to idle.
    /// Returns any pending GAP_FREE reservations that need to be rolled back.
    pub fn rollback(
        &self,
        addr: impl Into<SessionId>,
    ) -> Result<Vec<crate::control::sequence::gap_free::ReservationHandle>, &'static str> {
        let reservations = self
            .write_session(addr, |session| {
                debug_assert_eq!(session.tx_buffer.len(), session.tx_lease_scopes.len());
                session.tx_buffer.clear();
                session.tx_lease_scopes.clear();
                session.tx_dp_staged.clear();
                session.tx_body_tasks.clear();
                session.tx_ts_preview_rejected.clear();
                session.pending_publishes.clear();
                session.tx_state = TransactionState::Idle;
                session.tx_snapshot = None;
                session.tx_id = None;
                session.tx_vshards.clear();
                session.tx_read_set.clear();
                session.tx_reservation_vshards.clear();
                session.tx_reservation_owner = None;
                session.savepoints.clear();
                session.pending_offset_commits.clear();
                session.pending_field_inference.clear();
                session.clear_txn_access_mode();
                std::mem::take(&mut session.pending_sequence_reservations)
            })
            .unwrap_or_default();
        Ok(reservations)
    }

    /// Mark the current transaction as failed (after a query error inside BEGIN).
    pub fn fail_transaction(&self, addr: impl Into<SessionId>) {
        self.write_session(addr, |session| {
            if session.tx_state == TransactionState::InBlock {
                session.tx_state = TransactionState::Failed;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_physical::physical_plan::PhysicalPlan;
    use nodedb_physical::physical_task::PostSetOp;

    use crate::control::lease::QueryLeaseScope;
    use crate::types::{DatabaseId, TenantId};

    fn task() -> PhysicalTask {
        PhysicalTask {
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(1),
            plan: PhysicalPlan::Meta(nodedb_physical::physical_plan::MetaOp::WalAppend {
                payload: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    #[test]
    fn transaction_lifecycle() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5000".parse().unwrap();
        store.ensure_session(addr);

        assert_eq!(store.transaction_state(addr), TransactionState::Idle);

        store.begin(addr).unwrap();
        assert_eq!(store.transaction_state(addr), TransactionState::InBlock);

        store.commit(addr);
        assert_eq!(store.transaction_state(addr), TransactionState::Idle);

        store.begin(addr).unwrap();
        store.fail_transaction(addr);
        assert_eq!(store.transaction_state(addr), TransactionState::Failed);

        store.rollback(addr).unwrap();
        assert_eq!(store.transaction_state(addr), TransactionState::Idle);
    }

    #[test]
    fn commit_returns_lease_holders_after_transitioning_session_to_idle() {
        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6012".parse().expect("address");
        store.ensure_session(addr);
        store.begin(addr).expect("begin");

        let scope = Arc::new(QueryLeaseScope::empty());
        assert!(store.buffer_write(addr, task()));
        assert!(store.attach_tx_lease_scope_since(addr, 0, Arc::clone(&scope)));

        let (tasks, holders) = store.commit(addr);
        assert_eq!(tasks.len(), 1);
        assert_eq!(holders.len(), 1);
        assert!(
            holders[0]
                .as_ref()
                .is_some_and(|holder| Arc::ptr_eq(holder, &scope))
        );
        assert_eq!(store.transaction_state(addr), TransactionState::Idle);
        store.read_session(addr, |session| {
            assert!(session.tx_buffer.is_empty());
            assert!(session.tx_lease_scopes.is_empty());
        });

        // The returned holders, which `run_commit` owns, keep the scope alive
        // after the session has transitioned to Idle.
        assert_eq!(Arc::strong_count(&scope), 2);
        drop(holders);
        assert_eq!(Arc::strong_count(&scope), 1);
    }

    #[test]
    fn chain_access_mode_captures_active_mode_and_is_none_when_idle() {
        use nodedb_sql::txn_control::AccessMode;

        let store = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:6013".parse().expect("address");
        store.ensure_session(addr);

        assert_eq!(store.chain_access_mode(addr), None);

        store
            .begin_with_access(addr, Some(AccessMode::ReadOnly))
            .expect("begin ro");
        assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadOnly));
        store.fail_transaction(addr);
        assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadOnly));
        store.rollback(addr).expect("rollback");
        assert_eq!(store.chain_access_mode(addr), None);

        store.set_parameter(addr, "default_transaction_read_only".into(), "on".into());
        store
            .begin_with_access(addr, Some(AccessMode::ReadWrite))
            .expect("begin rw");
        assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadWrite));
        store.commit(addr);

        store.begin(addr).expect("begin default ro");
        assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadOnly));
        assert!(store.apply_transaction_read_only(addr, false, false));
        assert_eq!(store.chain_access_mode(addr), Some(AccessMode::ReadWrite));
    }
}
