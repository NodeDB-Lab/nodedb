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
                    // order. A commit that writes an edge or a label, or a
                    // period-locked collection whose reference table lives on
                    // another vShard, goes through Calvin too.
                    match crate::control::planner::period_lock::has_cross_shard_period_lock(
                        self.state,
                        self.buffered,
                    ) {
                        Err(error) => Some(AbortReason::Dispatch(error)),
                        Ok(cross_shard_period_lock) => {
                            if !matches!(leader, RouteDecision::Local)
                                || crate::control::planner::calvin::writes_sequenced_graph(
                                    self.buffered,
                                )
                                || cross_shard_period_lock
                            {
                                if !self.dp_staged.is_empty() {
                                    Some(AbortReason::Dispatch(crate::Error::FeatureNotSupported {
                                        detail: "Data-Plane staged writes require a local \
                                                 single-shard leader and cannot route through \
                                                 Calvin"
                                            .to_owned(),
                                    }))
                                } else {
                                    self.through_calvin(&publishes).await
                                }
                            } else {
                                self.led_here(vshard, publishes).await
                            }
                        }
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
#[path = "buffered_dispatch_tests.rs"]
mod tests;
