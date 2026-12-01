// SPDX-License-Identifier: BUSL-1.1

//! An owned `'static` system transaction for streaming loads across frames.

use std::sync::Arc;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::conn_scope::scoped_system_txn;
use crate::control::server::shared::session::{DmlTxnCtx, commit};
use crate::control::state::SharedState;
use crate::event::EventSource;

use super::data_plane::SystemTxnDataPlane;
use super::live::{commit_outcome_to_result, ended, rollback_owned_scope, spawn_drop_rollback};
use super::run::SystemTxnError;
use super::scope::SystemTxnScope;

/// An owned `'static` system transaction that outlives any single future.
///
/// End it with [`Self::commit`] or [`Self::rollback`]: both release its
/// staging overlay. If dropped uncommitted (for example on client disconnect),
/// its `Drop` spawns an async task to roll back its overlay.
pub struct OwnedSystemTxn {
    state: Arc<SharedState>,
    /// `None` once `commit`, `rollback`, or `drop` took it.
    scope: Option<SystemTxnScope>,
    identity: AuthenticatedIdentity,
    event_source: EventSource,
}

impl OwnedSystemTxn {
    /// Open a transaction block on a fresh private session owned by this
    /// handle, without altering the caller task's DDL buffer.
    pub fn begin(
        state: Arc<SharedState>,
        identity: AuthenticatedIdentity,
        event_source: EventSource,
    ) -> Result<Self, SystemTxnError> {
        let scope = SystemTxnScope::begin_without_ddl()
            .map_err(|source| SystemTxnError::Begin { source })?;
        Ok(Self {
            state,
            scope: Some(scope),
            identity,
            event_source,
        })
    }

    /// Borrow the DML routing context for this transaction's private session.
    pub fn txn_ctx(&self) -> crate::Result<DmlTxnCtx<'_>> {
        let scope = self.scope.as_ref().ok_or_else(ended)?;
        Ok(scope.ctx())
    }

    /// Commit every staged write atomically and release the staging overlay.
    pub async fn commit(mut self) -> Result<(), SystemTxnError> {
        let scope = self
            .scope
            .take()
            .ok_or_else(ended)
            .map_err(|source| SystemTxnError::CommitFailed { source })?;
        let dp = SystemTxnDataPlane {
            state: &self.state,
            event_source: self.event_source,
            applied_key: None,
        };
        let outcome = scoped_system_txn(commit::run_commit(
            scope.sessions(),
            scope.session_id(),
            &self.identity,
            &self.state,
            &dp,
        ))
        .await;
        commit_outcome_to_result(outcome)
    }

    /// Discard every staged write and release the staging overlay.
    pub async fn rollback(mut self) {
        let Some(scope) = self.scope.take() else {
            return;
        };
        scoped_system_txn(rollback_owned_scope(
            &self.state,
            &scope,
            &self.identity,
            self.event_source,
            "rollback of an owned system transaction",
        ))
        .await;
    }
}

impl Drop for OwnedSystemTxn {
    fn drop(&mut self) {
        let Some(scope) = self.scope.take() else {
            return;
        };
        spawn_drop_rollback(
            Some(Arc::clone(&self.state)),
            scope,
            self.identity.clone(),
            self.event_source,
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::time::{Duration, Instant};

    use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
    use nodedb_types::{DatabaseId, TenantId};
    use tokio::sync::mpsc;

    use super::*;
    use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
    use crate::bridge::envelope::{Payload, Response, Status};
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::server::shared::session::{conn_scope, ddl_buffer};
    use crate::types::{Lsn, TxnId, VShardId};
    use crate::wal::WalManager;

    fn fixture() -> (Arc<SharedState>, CoreChannelDataSide, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("owned_txn.wal")).expect("wal"));
        let (dispatcher, mut sides) = Dispatcher::new(1, 64);
        let side = sides.pop().expect("one data side");
        let state = SharedState::new(dispatcher, wal).expect("shared state");
        crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
        (state, side, directory_guard(dir))
    }

    fn directory_guard(dir: tempfile::TempDir) -> tempfile::TempDir {
        dir
    }

    fn identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            0,
            "_owned_txn_test",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn staged_task(vshard: u32) -> PhysicalTask {
        PhysicalTask {
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(vshard),
            plan: PhysicalPlan::Meta(MetaOp::WalAppend {
                payload: Vec::new(),
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    async fn serve_drops(
        state: Arc<SharedState>,
        mut side: CoreChannelDataSide,
        stop: Arc<AtomicBool>,
        drop_tx: mpsc::Sender<TxnId>,
    ) {
        let deadline = Instant::now() + Duration::from_secs(5);
        while !stop.load(Ordering::Relaxed) && Instant::now() < deadline {
            if let Ok(request) = side.request_rx.try_pop() {
                let request = request.inner;
                if let PhysicalPlan::Meta(MetaOp::DropTxnOverlay { txn_id }) = request.plan {
                    let _ = drop_tx.try_send(txn_id);
                }
                let response = Response {
                    request_id: request.request_id,
                    status: Status::Ok,
                    attempt: 1,
                    partial: false,
                    payload: Payload::empty(),
                    watermark_lsn: Lsn::ZERO,
                    error_code: None,
                    stage_vote: None,
                    read_vshards: crate::types::ReadShards::new(),
                    write_set: Vec::new(),
                };
                side.response_tx
                    .try_push(BridgeResponse { inner: response })
                    .expect("fake response queue has capacity");
            }
            state.poll_and_route_responses();
            tokio::task::yield_now().await;
        }
    }

    #[tokio::test]
    async fn dropping_uncommitted_owned_txn_rolls_back_overlay_and_keeps_outer_ddl_inactive() {
        let (state, side, _dir) = fixture();
        let stop = Arc::new(AtomicBool::new(false));
        let (drop_tx, mut drop_rx) = mpsc::channel(4);
        let responder = tokio::spawn(serve_drops(
            Arc::clone(&state),
            side,
            Arc::clone(&stop),
            drop_tx,
        ));

        let expected_id = conn_scope::scoped(async {
            assert!(!ddl_buffer::is_active());
            let txn =
                OwnedSystemTxn::begin(Arc::clone(&state), identity(), EventSource::ImplicitClient)
                    .expect("begin owned txn");
            assert!(
                !ddl_buffer::is_active(),
                "OwnedSystemTxn must not activate outer connection DDL buffer"
            );
            let ctx = txn.txn_ctx().expect("txn_ctx");
            let id = ctx.sessions.tx_id(ctx.session_id).expect("tx_id");
            assert!(ctx.sessions.buffer_write(ctx.session_id, staged_task(0)));
            drop(txn);
            id
        })
        .await;

        let got = tokio::time::timeout(Duration::from_secs(5), drop_rx.recv())
            .await
            .expect("drop rollback must complete within timeout");
        assert_eq!(got, Some(expected_id));

        stop.store(true, Ordering::Relaxed);
        responder.await.expect("responder finishes");
    }

    #[tokio::test]
    async fn explicit_rollback_and_empty_commit_consume_scope() {
        let (state, side, _dir) = fixture();
        let stop = Arc::new(AtomicBool::new(false));
        let (drop_tx, mut drop_rx) = mpsc::channel(4);
        let responder = tokio::spawn(serve_drops(
            Arc::clone(&state),
            side,
            Arc::clone(&stop),
            drop_tx,
        ));

        let empty =
            OwnedSystemTxn::begin(Arc::clone(&state), identity(), EventSource::ImplicitClient)
                .expect("begin empty");
        empty.commit().await.expect("empty commit");
        assert!(drop_rx.try_recv().is_err());

        let rolled =
            OwnedSystemTxn::begin(Arc::clone(&state), identity(), EventSource::ImplicitClient)
                .expect("begin rolled");
        let expected_id = {
            let ctx = rolled.txn_ctx().expect("txn_ctx");
            let id = ctx.sessions.tx_id(ctx.session_id).expect("tx_id");
            assert!(ctx.sessions.buffer_write(ctx.session_id, staged_task(0)));
            id
        };
        rolled.rollback().await;
        assert_eq!(drop_rx.try_recv().ok(), Some(expected_id));

        stop.store(true, Ordering::Relaxed);
        responder.await.expect("responder finishes");
    }
}
