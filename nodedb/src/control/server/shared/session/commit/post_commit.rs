// SPDX-License-Identifier: BUSL-1.1

//! The side effects a COMMIT runs once every buffered write is durable:
//! metering, identity restarts, reservation release, the session drain, the
//! overlay release, deferred offsets, GAP_FREE finalize, deferred index DDL
//! effects, inferred fields, cursors and NOTIFY.

use nodedb_cluster::calvin::types::ReleaseReason;
use nodedb_physical::physical_task::PhysicalTask;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::state::SharedState;

use super::super::connection::SessionId;
use super::super::ddl_effect::DeferredDdlEffect;
use super::super::outcome::{AbortReason, CommitOutcome, TxnDataPlane};
use super::super::overlay_drop::drop_txn_overlay;
use super::super::reservation_release;
use super::super::state::DpStagedMarker;
use super::super::store::SessionStore;
use super::metering::{BufferedWriteScope, meter_committed_buffered_writes};
use super::restart_identity::restart_truncated_identities;

/// A transaction whose every buffered write is durable, with what its side
/// effects read.
pub(super) struct CommittedTxn<'a, D: TxnDataPlane> {
    pub sessions: &'a SessionStore,
    pub session_id: SessionId,
    pub identity: &'a AuthenticatedIdentity,
    pub state: &'a SharedState,
    pub dp: &'a D,
    /// The peeked buffer: the tasks the commit replayed.
    pub buffered: &'a [PhysicalTask],
    /// Peeked Data-Plane staged write markers for the transaction.
    pub dp_staged: &'a [DpStagedMarker],
    pub metering_scopes: &'a [BufferedWriteScope<'a>],
    /// The engine side effects the transaction's index DDL deferred.
    pub deferred_effects: Vec<DeferredDdlEffect>,
}

/// Run every post-commit side effect of `txn`. Returns
/// [`CommitOutcome::Committed`], or an abort when a deferred index DDL
/// effect fails.
pub(super) async fn finish_committed<D: TxnDataPlane>(txn: CommittedTxn<'_, D>) -> CommitOutcome {
    let CommittedTxn {
        sessions,
        session_id,
        identity,
        state,
        dp,
        buffered,
        dp_staged,
        metering_scopes,
        deferred_effects,
    } = txn;
    let tenant_id = identity.tenant_id;
    // Every buffered write durably committed. Meter the non-stageable
    // ("Buffered") writes now — the first point their dispatch happened. A
    // stageable ("Staged") write was already metered at STATEMENT time
    // (`staging_gate::stage_write`, when it applied to the per-transaction
    // overlay), and is re-identified and skipped here by the exact same
    // `is_stageable_write` predicate `route_in_tx_write` uses to route it —
    // metering it again here will double-bill it, since it is buffered for
    // durable replay same as a non-stageable write. `buffered` still holds
    // the peeked (not yet drained) task list, so this reads the same tasks
    // `dispatch_single_shard` / `run_commit_calvin` replayed.
    meter_committed_buffered_writes(state, buffered, metering_scopes);

    // A staged `TRUNCATE ... RESTART IDENTITY` resets its sequences only
    // here, once the truncate is durable; a ROLLBACK never reaches this.
    restart_truncated_identities(state, tenant_id, buffered);

    // Release this transaction's read reservations (belt-and-suspenders: the
    // Calvin batch's `on_txn_complete` already releases the owner for keys in the
    // batch — this covers reserved keys not in it) while the owner is still set,
    // before `sessions.commit` drains the session below.
    reservation_release::release_session_reservations(
        state,
        sessions,
        session_id,
        ReleaseReason::Commit,
    )
    .await;
    // Capture the transaction's overlay identity and touched vShards BEFORE
    // `sessions.commit` clears them.
    let (staged_txn_id, staged_vshards) = sessions.txn_identity(session_id);
    // Transition the session out of the block NOW — this drains the write buffer
    // and clears snapshot/txn state, moving the session to `Idle`. The aligned
    // descriptor-lease scope holders stay owned here until the drain-bearing
    // flushes below, which cannot wait on a hold this session still owns.
    let (_drained_tasks, lease_scopes) = sessions.commit(session_id);

    // Release the per-transaction staging overlay on every vShard that hosted a
    // staged write, only after the durable batch(es) have flushed. Combines
    // `staged_vshards` (`tx_vshards`) with `buffered` and `dp_staged` so a
    // DP-staged transaction with an empty `tx_buffer` still drops its overlay.
    if let Some(txn_id) = buffered.first().and_then(|t| t.txn_id).or(staged_txn_id) {
        let mut dropped = std::collections::HashSet::new();
        for vshard_id in buffered
            .iter()
            .map(|t| t.vshard_id)
            .chain(staged_vshards)
            .chain(dp_staged.iter().map(|m| m.vshard_id))
        {
            if dropped.insert(vshard_id) {
                // The transaction is already durable at this point; a teardown
                // failure (e.g. the vShard's leader moved and the drop can no
                // longer reach the overlay) cannot un-commit it, so it is
                // surfaced at ERROR and the remaining vShards are still reaped
                // rather than aborting a committed transaction. `drop_txn_overlay`
                // already retries a transient remote failure until its cleanup
                // deadline (see `retry_not_leader`); a drop that still fails
                // after that budget strands a bounded, invisible (the
                // `txn_id` is never reused) overlay on the unreachable former
                // leader, cleared on that node's restart and visible meanwhile
                // via `active_txn_overlays`.
                if let Err(e) = drop_txn_overlay(state, dp, tenant_id, vshard_id, txn_id).await {
                    tracing::error!(
                        vshard = vshard_id.as_u32(),
                        error = %e,
                        "failed to release per-transaction staging overlay after commit"
                    );
                }
            }
        }
    }

    // Flush pending offset commits (deferred from COMMIT OFFSET inside
    // transaction) through the replicated catalog, so every node holds them.
    let pending_offsets = sessions.take_pending_offsets(session_id);
    for pending_offset in pending_offsets {
        if let Err(e) =
            crate::control::server::shared::ddl::neutral::consumer_group::commit::commit_group_offsets(
                state,
                pending_offset.database_id,
                pending_offset.tenant_id,
                &pending_offset.stream,
                &pending_offset.group,
                vec![crate::event::cdc::consumer_group::types::PartitionOffset::new(
                    pending_offset.partition_id,
                    pending_offset.offset,
                )],
            )
            .await
        {
            tracing::warn!(
                stream = %pending_offset.stream,
                group = %pending_offset.group,
                partition = pending_offset.partition_id,
                error = %e.message,
                "failed to commit deferred offset"
            );
        }
    }

    // Finalize GAP_FREE reservations (numbers become permanent).
    let reservations = sessions.take_pending_reservations(session_id);
    for handle in &reservations {
        state.sequence_registry.gap_free_manager().commit(handle);
        // Log to _system.sequence_log.
        {
            let catalog = state.credentials.catalog();
            crate::control::sequence::log::log_reservation(
                catalog,
                &crate::control::sequence::log::committed(
                    &handle.name,
                    handle.value,
                    &identity.username,
                    handle.database_id,
                    handle.tenant_id,
                ),
            );
        }
    }

    // The durable batch has flushed, so these holds have no remaining job.
    // Released BEFORE the field-inference merge below: it proposes a
    // descriptor version bump, which drains every lease at the prior version —
    // including one this committing session still owns, which will never
    // drain.
    drop(lease_scopes);

    // Index DDL's engine work follows its catalog entries: backfills, index
    // teardown, analyzer bindings and sorted-index trees. A failure after the
    // catalog landed reports as an abort.
    if let Err(error) =
        crate::control::server::shared::ddl::neutral::deferred_effects::run_deferred_effects(
            state,
            deferred_effects,
        )
        .await
    {
        super::super::ddl_buffer::discard();
        let _ = super::super::pending_shard_reads::take();
        let _ = sessions.take_pending_field_inference(session_id);
        sessions.close_non_hold_cursors(session_id);
        sessions.discard_pending_notifies(session_id);
        return CommitOutcome::Aborted {
            reason: AbortReason::DdlPropose(error),
        };
    }

    // Record the schema fields this transaction's writes inferred, deferred
    // from statement time (`staging_gate`-buffered writes are planned against
    // the descriptor version a statement-time bump will invalidate). The
    // transaction is already durable, so a failure here is logged, not raised:
    // the projection is rebuildable and the next write re-supplies the fields.
    for pending in sessions.take_pending_field_inference(session_id) {
        if let Err(error) = crate::control::catalog_entry::merge_collection_fields_replicated(
            state,
            pending.database_id,
            pending.tenant_id,
            &pending.collection,
            None,
            &pending.fields,
        )
        .await
        {
            tracing::warn!(
                collection = %pending.collection,
                error = %error,
                "failed to record inferred schema fields after commit"
            );
        }
    }

    // Close non-WITH-HOLD cursors on transaction end.
    sessions.close_non_hold_cursors(session_id);
    // Flush NOTIFY messages buffered during this transaction.
    sessions.flush_pending_notifies(session_id, identity.tenant_id, &state.notify_bus);
    CommitOutcome::Committed
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::{Arc, Mutex};

    use nodedb_cluster::calvin::types::IncarnationKind;
    use nodedb_cluster::{DescriptorId, DescriptorKind};
    use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan, ResolvedTxnOpen, ResolvedTxnPart};
    use nodedb_types::id::{RequestId, VShardId};
    use nodedb_types::{DatabaseId, Lsn, QualifiedCollection, TenantId};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::envelope::{Payload, Response, Status};
    use crate::control::lease::QueryLeaseScope;
    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::identity::{DatabaseSet, Role};
    use crate::control::server::shared::session::commit::run::run_commit;
    use crate::control::server::shared::session::state::TransactionState;
    use crate::wal::WalManager;

    #[derive(Default)]
    struct RecordingDp {
        seen: Mutex<Vec<PhysicalTask>>,
    }

    impl TxnDataPlane for RecordingDp {
        fn dispatch_no_wal<'a>(
            &'a self,
            task: PhysicalTask,
        ) -> Pin<Box<dyn Future<Output = crate::Result<Response>> + Send + 'a>> {
            let payload = match &task.plan {
                PhysicalPlan::Meta(MetaOp::ResolveTxnPart { part, .. }) => {
                    let reply = ResolvedTxnPart {
                        index: *part,
                        bytes: Vec::new(),
                        done: true,
                        opened: (*part == 0).then_some(ResolvedTxnOpen {
                            len: 0,
                            op_count: 0,
                            ts_rejected: Vec::new(),
                        }),
                    };
                    Payload::from_vec(zerompk::to_msgpack_vec(&reply).expect("encode reply"))
                }
                _ => Payload::empty(),
            };
            self.seen.lock().expect("lock").push(task);
            Box::pin(async move {
                Ok(Response {
                    request_id: RequestId::new(1),
                    status: Status::Ok,
                    attempt: 1,
                    partial: false,
                    payload,
                    watermark_lsn: Lsn::ZERO,
                    error_code: None,
                    stage_vote: None,
                    read_vshards: crate::types::ReadShards::new(),
                    write_set: Vec::new(),
                })
            })
        }

        fn event_source(&self) -> crate::event::EventSource {
            crate::event::EventSource::User
        }
    }

    #[tokio::test]
    async fn dp_staged_commit_resolves_with_session_txn_id_and_drops_overlay() {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("dp-post.wal")).expect("wal"));
        let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        let mut stored = StoredCollection::stamped_for_test(1, "orders", "owner");
        stored.descriptor_version = 3;
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &stored)
            .expect("put collection");
        let desc = DescriptorId::new(
            DatabaseId::DEFAULT.as_u64(),
            1,
            DescriptorKind::Collection,
            "orders",
        );
        state.lease_refcount.increment(&desc, 3);
        let scope = Arc::new(QueryLeaseScope::new(vec![(desc, 3)], &state).expect("scope"));

        let sessions = SessionStore::new();
        let addr: std::net::SocketAddr = "127.0.0.1:5323".parse().expect("addr");
        sessions.ensure_session(addr);
        sessions.begin(addr).expect("begin");
        let expected_txn_id = sessions.tx_id(addr).expect("tx_id");
        assert!(sessions.record_dp_staged(
            addr,
            DpStagedMarker {
                vshard_id: VShardId::new(3),
                database_id: DatabaseId::DEFAULT,
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
                incarnation_kind: IncarnationKind::Collection,
                sum_targets: Vec::new(),
                adds_storage: true,
                lease_scope: Some(Arc::clone(&scope)),
            },
        ));
        drop(scope);

        let identity = AuthenticatedIdentity::new_internal_service(
            0,
            "_post_commit_test",
            TenantId::new(1),
            vec![Role::Superuser],
            true,
            None,
            DatabaseSet::All,
        );
        let dp = RecordingDp::default();
        let outcome = run_commit(&sessions, SessionId::from(&addr), &identity, &state, &dp).await;
        assert!(matches!(outcome, CommitOutcome::Committed));
        assert_eq!(sessions.transaction_state(addr), TransactionState::Idle);
        assert!(sessions.dp_staged_markers(addr).is_empty());

        let seen = dp.seen.lock().expect("seen");
        assert_eq!(seen.len(), 2);
        assert!(matches!(
            &seen[0].plan,
            PhysicalPlan::Meta(MetaOp::ResolveTxnPart { txn_id, plans, part: 0, .. })
                if *txn_id == expected_txn_id && plans.is_empty()
        ));
        assert!(matches!(
            &seen[1].plan,
            PhysicalPlan::Meta(MetaOp::DropTxnOverlay { txn_id }) if *txn_id == expected_txn_id
        ));
        assert_eq!(seen[1].vshard_id, VShardId::new(3));
    }
}
