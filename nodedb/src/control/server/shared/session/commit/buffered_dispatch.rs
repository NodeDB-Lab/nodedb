// SPDX-License-Identifier: BUSL-1.1

//! Dispatch a COMMIT's buffered writes once its buffered DDL is finalized.
//!
//! - A multi-shard batch goes through Calvin's Vote/Verdict barrier.
//! - A single-shard batch goes through Calvin too when its vShard's leader
//!   is not this node, or when it writes an edge or a label.
//! - Any other single-shard batch dispatches here as one interactive
//!   transaction record.
//!
//! No read is checked here. Each path hands the transaction's reads and its
//! snapshot ordinal to the apply, which validates them on every replica as
//! the writes install, so nothing can commit between the check and the
//! install. Every abort undoes the finalized DDL first.

use std::collections::BTreeSet;

use nodedb_cluster::PendingDdlObject;
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::gateway::RouteDecision;
use crate::control::planner::calvin::{DispatchClass, classify_dispatch_with_staged};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;
use crate::types::VShardId;
use crate::wal::RedoPublish;

use super::super::commit_calvin;
use super::super::connection::SessionId;
use super::super::outcome::{AbortReason, CommitOutcome, TxnDataPlane};
use super::super::read_set::ReadSetEntry;
use super::super::reservation_release;
use super::super::state::DpStagedMarker;
use super::super::store::SessionStore;
use super::ddl_steps::compensate_finalized_ddl;
use super::single_shard::{SingleShardCommit, dispatch_single_shard};
use super::ts_rejections::RejectedByCollection;

/// One COMMIT's buffered batch, and what its dispatch reads.
pub(super) struct BufferedCommit<'a, D> {
    pub sessions: &'a SessionStore,
    pub session_id: SessionId,
    pub identity: &'a AuthenticatedIdentity,
    pub state: &'a SharedState,
    pub dp: &'a D,
    pub buffered: &'a [PhysicalTask],
    pub dp_staged: &'a [DpStagedMarker],
    pub read_set: &'a [ReadSetEntry],
    /// The ordinal the apply validates `read_set` and the written keys at.
    /// `None` for a transaction with no snapshot and no read.
    pub snapshot_ordinal: Option<i64>,
    pub ts_preview: &'a RejectedByCollection,
}

impl<D: TxnDataPlane> BufferedCommit<'_, D> {
    /// Dispatch the batch, whose reads touch `read_vshards`. Returns the
    /// abort outcome, or `None` once every buffered write is durable. An
    /// abort undoes `ddl_compensation`.
    pub(super) async fn dispatch(
        &self,
        read_vshards: &BTreeSet<u32>,
        publishes: Vec<RedoPublish>,
        ddl_compensation: &Option<Vec<PendingDdlObject>>,
    ) -> Option<CommitOutcome> {
        let staged_vshards = self.dp_staged.iter().map(|m| m.vshard_id);
        let reason =
            match classify_dispatch_with_staged(self.buffered, read_vshards, staged_vshards) {
                DispatchClass::MultiShard { .. } => {
                    if !self.dp_staged.is_empty() {
                        Some(AbortReason::Dispatch(crate::Error::FeatureNotSupported {
                            detail: "Data-Plane staged writes do not support multi-shard commit"
                                .to_owned(),
                        }))
                    } else {
                        self.through_calvin(&publishes).await
                    }
                }
                DispatchClass::SingleShard { vshard } => {
                    let leader = crate::control::gateway::live_leaders::resolve_live_decision(
                        self.state,
                        vshard.as_u32(),
                    );
                    // The interactive transaction WAL record belongs to this
                    // coordinator. A remote leader never takes it as a bare
                    // Data-Plane LSN, so a commit led elsewhere goes through
                    // Calvin, with its leader routing, durability and apply
                    // order. A commit that writes an edge or a label goes too:
                    // every edge and label version takes a Calvin ordinal, which
                    // orders it against a TRUNCATE's cut and a pinned read cut on
                    // every replica.
                    if !matches!(leader, RouteDecision::Local)
                        || crate::control::planner::calvin::writes_sequenced_graph(self.buffered)
                    {
                        if !self.dp_staged.is_empty() {
                            Some(AbortReason::Dispatch(crate::Error::FeatureNotSupported {
                                detail: "Data-Plane staged writes require a local single-shard \
                                     leader and cannot route through Calvin"
                                    .to_owned(),
                            }))
                        } else {
                            self.through_calvin(&publishes).await
                        }
                    } else {
                        self.led_here(vshard, publishes).await
                    }
                }
            }?;
        compensate_finalized_ddl(self.state, ddl_compensation).await;
        reservation_release::release_and_rollback(
            self.state,
            self.sessions,
            self.session_id,
            self.identity,
            self.dp,
        )
        .await;
        Some(CommitOutcome::Aborted { reason })
    }

    /// Flush the batch through Calvin's durable Vote/Verdict barrier,
    /// leader-routed. Every participant's apply validates the reads homed on
    /// it at the snapshot and answers an ABORT verdict with a serialization
    /// abort (SQLSTATE 40001).
    async fn through_calvin(&self, publishes: &[RedoPublish]) -> Option<AbortReason> {
        commit_calvin::run_commit_calvin(
            self.sessions,
            self.session_id,
            self.state,
            commit_calvin::CalvinCommit {
                buffered: self.buffered,
                tenant_id: self.identity.tenant_id,
                reads: self.read_set,
                snapshot_ordinal: self.snapshot_ordinal,
                event_source: self.dp.event_source(),
                publishes,
                applied_key: self.dp.applied_key().zip(self.dp.applied_key_vshard()),
                ts_preview: self.ts_preview,
                user_roles: self.identity.role_names(),
            },
        )
        .await
    }

    /// Dispatch the batch to `vshard`, whose leader is this node. The redo
    /// record carries the reads and the snapshot, and its apply validates
    /// them.
    async fn led_here(&self, vshard: VShardId, publishes: Vec<RedoPublish>) -> Option<AbortReason> {
        dispatch_single_shard(
            self.state,
            self.dp,
            SingleShardCommit {
                sessions: self.sessions,
                session_id: self.session_id,
                buffered: self.buffered,
                dp_staged: self.dp_staged,
                identity: self.identity,
                vshard_id: vshard,
                publishes,
                ts_preview: self.ts_preview,
                reads: self.read_set,
                snapshot_ordinal: self.snapshot_ordinal,
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, RwLock};

    use nodedb_cluster::RoutingTable;
    use nodedb_cluster::calvin::types::IncarnationKind;
    use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::envelope::Response;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::server::shared::session::commit::run::run_commit;
    use crate::control::server::shared::session::state::TransactionState;
    use crate::wal::WalManager;

    struct UnreachedDp;

    impl TxnDataPlane for UnreachedDp {
        fn dispatch_no_wal<'a>(
            &'a self,
            _task: PhysicalTask,
        ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
            Box::pin(async {
                Err(crate::Error::Internal {
                    detail: "unexpected dispatch".into(),
                })
            })
        }

        fn event_source(&self) -> crate::event::EventSource {
            crate::event::EventSource::User
        }
    }

    fn identity() -> AuthenticatedIdentity {
        AuthenticatedIdentity::new_internal_service(
            0,
            "_dispatch_test",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        )
    }

    fn dp_marker(vshard: u32, collection: &str) -> DpStagedMarker {
        DpStagedMarker {
            vshard_id: VShardId::new(vshard),
            database_id: DatabaseId::DEFAULT,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            incarnation_kind: IncarnationKind::Collection,
            sum_targets: Vec::new(),
            adds_storage: false,
            lease_scope: None,
        }
    }

    #[tokio::test]
    async fn dp_staged_multishard_and_remote_leader_refuse_with_feature_not_supported() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("dp-dispatch.wal")).expect("wal"),
        );
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let mut state = SharedState::new(dispatcher, wal).expect("state");

        // Multi-shard DP-staged commit refuses and rolls back session state.
        let sessions = SessionStore::new();
        let addr_multi: std::net::SocketAddr = "127.0.0.1:5340".parse().expect("addr");
        sessions.ensure_session(addr_multi);
        sessions.begin(addr_multi).expect("begin");
        assert!(sessions.record_dp_staged(addr_multi, dp_marker(1, "a")));
        assert!(sessions.record_dp_staged(addr_multi, dp_marker(2, "b")));
        match run_commit(
            &sessions,
            SessionId::from(&addr_multi),
            &identity(),
            &state,
            &UnreachedDp,
        )
        .await
        {
            CommitOutcome::Aborted {
                reason: AbortReason::Dispatch(crate::Error::FeatureNotSupported { .. }),
            } => {}
            _ => panic!("expected FeatureNotSupported abort for multi-shard DP-staged commit"),
        }
        assert_eq!(
            sessions.transaction_state(addr_multi),
            TransactionState::Idle
        );
        assert!(sessions.dp_staged_markers(addr_multi).is_empty());

        // Single-shard DP-staged commit with a remote leader refuses too.
        let routing = Arc::new(RwLock::new(RoutingTable::uniform(2, &[9, 10], 2)));
        Arc::get_mut(&mut state)
            .expect("sole state")
            .cluster_routing = Some(routing);
        let addr_remote: std::net::SocketAddr = "127.0.0.1:5341".parse().expect("addr");
        sessions.ensure_session(addr_remote);
        sessions.begin(addr_remote).expect("begin");
        assert!(sessions.record_dp_staged(addr_remote, dp_marker(0, "a")));
        match run_commit(
            &sessions,
            SessionId::from(&addr_remote),
            &identity(),
            &state,
            &UnreachedDp,
        )
        .await
        {
            CommitOutcome::Aborted {
                reason: AbortReason::Dispatch(crate::Error::FeatureNotSupported { .. }),
            } => {}
            _ => panic!("expected FeatureNotSupported abort for remote-leader DP-staged commit"),
        }
        assert_eq!(
            sessions.transaction_state(addr_remote),
            TransactionState::Idle
        );
        assert!(sessions.dp_staged_markers(addr_remote).is_empty());
    }
}
