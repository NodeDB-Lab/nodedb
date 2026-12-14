// SPDX-License-Identifier: BUSL-1.1

//! A write the funnel enqueued on its core, and the response phase that
//! finishes it.
//!
//! The enqueue and the response phase are separate so a caller can enqueue
//! writes in a fixed order and collect their outcomes in any order. The
//! data-group apply loop does this: it enqueues committed entries in log
//! order and collects each outcome independently, so one parked write never
//! holds back the writes behind it.

use crate::bridge::envelope::{ErrorCode, Status};
use crate::control::state::SharedState;
use crate::control::write_resolve::MAX_WRITE_RESOLVE_RETRIES;

use super::super::params::{
    ChangeFeedOwner, SubmitOutcome, SubmitWrite, WalDurability, WriteOrdering,
};
use super::driver::enqueue_write;
use super::response::{ResponsePhaseInput, collect_classify_and_finish};

/// A write past its enqueue.
pub(crate) struct PendingWrite {
    stage: Stage,
}

enum Stage {
    /// The write has its outcome already: the Calvin scheduler applied it.
    Done(SubmitOutcome),
    /// A core holds the write. The response phase collects its outcome.
    Dispatched(Box<ResponsePhaseInput>),
    /// Ownership moved into `finish`.
    Taken,
}

impl PendingWrite {
    pub(super) fn done(outcome: SubmitOutcome) -> Self {
        Self {
            stage: Stage::Done(outcome),
        }
    }

    pub(super) fn dispatched(input: ResponsePhaseInput) -> Self {
        Self {
            stage: Stage::Dispatched(Box::new(input)),
        }
    }

    /// Collect the outcome, classify it, and run every step a completed write
    /// still owes before it is acknowledged.
    ///
    /// See [`SubmitOutcome`] for what comes back.
    pub(crate) async fn finish(mut self, shared: &SharedState) -> crate::Result<SubmitOutcome> {
        match std::mem::replace(&mut self.stage, Stage::Taken) {
            Stage::Done(outcome) => Ok(outcome),
            Stage::Dispatched(input) => collect_classify_and_finish(shared, *input).await,
            Stage::Taken => unreachable!("PendingWrite::finish consumes self"),
        }
    }
}

impl Drop for PendingWrite {
    fn drop(&mut self) {
        if let Stage::Dispatched(mut input) = std::mem::replace(&mut self.stage, Stage::Taken)
            && let Some(late) = input.late_parts.take()
            && tokio::runtime::Handle::try_current().is_ok()
        {
            late.spawn(input.deferred_guards.take());
        }
    }
}

/// Admit, make durable, enqueue, collect, and publish one write.
///
/// A live timeseries ingest resolves its rows before its record is appended
/// (`driver`). Its install refuses with `OllpRetryRequired`, cancelling the
/// record, when a concurrent write changed the collection schema since the
/// resolve. It is then submitted again, up to
/// [`MAX_WRITE_RESOLVE_RETRIES`] times, and resolves against the new schema.
///
/// See [`SubmitOutcome`] for what comes back.
pub(crate) async fn submit_write(
    shared: &SharedState,
    params: SubmitWrite,
) -> crate::Result<SubmitOutcome> {
    let mut params = params;
    let mut attempt: u32 = 0;
    loop {
        let retry = timeseries_retry(&params);
        let outcome = enqueue_write(shared, params).await?.finish(shared).await?;
        match retry {
            Some(next) if refused_for_drift(&outcome) && attempt < MAX_WRITE_RESOLVE_RETRIES => {
                attempt += 1;
                params = next;
            }
            _ => return Ok(outcome),
        }
    }
}

/// A copy of `params` to submit again when its install refuses for schema
/// drift: a live, autocommit, unresolved timeseries ingest the funnel
/// appends. `None` for every other write.
fn timeseries_retry(params: &SubmitWrite) -> Option<SubmitWrite> {
    let WalDurability::AppendHere {
        now_override,
        apply_key: 0,
        commit_hlc,
        change_position: None,
        system_ordinal: None,
        config_pins: None,
    } = &params.durability
    else {
        return None;
    };
    if params.txn_id.is_some()
        || !matches!(params.ordering, WriteOrdering::Gate)
        || !crate::control::write_resolve::is_unresolved_ingest(&params.plan)
    {
        return None;
    }
    let change_feed = match &params.change_feed {
        ChangeFeedOwner::LocalApply => ChangeFeedOwner::LocalApply,
        ChangeFeedOwner::Unowned => ChangeFeedOwner::Unowned,
        ChangeFeedOwner::Replicated { .. } => return None,
    };
    Some(SubmitWrite {
        tenant_id: params.tenant_id,
        database_id: params.database_id,
        vshard_id: params.vshard_id,
        stream: params.stream,
        plan: params.plan.clone(),
        trace_id: params.trace_id,
        event_source: params.event_source,
        txn_id: None,
        user_id: params.user_id.clone(),
        user_roles: params.user_roles.clone(),
        durability: WalDurability::AppendHere {
            now_override: *now_override,
            apply_key: 0,
            commit_hlc: *commit_hlc,
            change_position: None,
            system_ordinal: None,
            config_pins: None,
        },
        ordering: WriteOrdering::Gate,
        change_feed,
    })
}

/// Whether the core refused the write because the collection schema moved
/// between its resolve and its install.
fn refused_for_drift(outcome: &SubmitOutcome) -> bool {
    outcome.response.status == Status::Error
        && outcome.response.error_code.as_deref() == Some(&ErrorCode::OllpRetryRequired)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    use tokio::sync::{Mutex, oneshot};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::bridge::envelope::{Payload, Response, Status};
    use crate::control::server::dispatch_utils::submit_write::funnel::answer::Answer;
    use crate::control::server::dispatch_utils::submit_write::funnel::dispatch::HeldGuards;
    use crate::control::server::dispatch_utils::submit_write::funnel::late_parts::LateParts;
    use crate::control::server::shared::write_admission::WriteOrder;
    use crate::control::server::wal_dispatch::GroupOrigin;
    use crate::types::{DatabaseId, Lsn, RequestId, TenantId, VShardId};
    use crate::wal::WalManager;

    fn test_response() -> Response {
        Response {
            request_id: RequestId::new(1),
            status: Status::Error,
            attempt: 0,
            partial: false,
            payload: Payload::empty(),
            watermark_lsn: Lsn::new(0),
            read_vshards: Default::default(),
            error_code: None,
            stage_vote: None,
            write_set: Vec::new(),
        }
    }

    fn test_pending(
        state: &Arc<SharedState>,
        order_lock: Arc<Mutex<()>>,
    ) -> (PendingWrite, oneshot::Sender<Response>) {
        let req_id = RequestId::new(1);
        let rx = state.tracker.register(req_id);
        let (late_tx, late_rx) = oneshot::channel();
        let guard = order_lock.try_lock_owned().expect("lock order mutex");
        let input = ResponsePhaseInput {
            request_id: req_id,
            answer: Answer::Unminted {
                rx,
                deadline: None,
                max_result_bytes: 1024,
            },
            max_result_bytes: 1024,
            deadline: None,
            dispatch_started: Instant::now(),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            wal_lsn: None,
            group_origin: Some(GroupOrigin { lsn: Lsn::new(1) }),
            upstream_commit_hlc: None,
            apply_key: 0,
            event_source: crate::event::EventSource::User,
            post_apply: Some("c".into()),
            funnel_redo_engine: None,
            change_set: None,
            change_marker: None,
            deferred_guards: Some(HeldGuards {
                _admission: None,
                _order: Some(guard),
                _unscheduled: None,
                _write_order: WriteOrder::default(),
            }),
            user_write: None,
            late_parts: Some(LateParts {
                response: late_rx,
                wal: Arc::clone(&state.wal),
                tenant_id: TenantId::new(1),
                vshard_id: VShardId::new(0),
                database_id: DatabaseId::DEFAULT,
                collection: "c".into(),
                origin: GroupOrigin { lsn: Lsn::new(1) },
                apply_key: 0,
                event_source: crate::event::EventSource::User,
                commit_hlc: None,
            }),
        };
        (PendingWrite::dispatched(input), late_tx)
    }

    async fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tmpdir");
        let wal =
            Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
        let (dispatcher, _) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (state, dir)
    }

    #[tokio::test]
    async fn dropping_pending_write_spawns_late_parts_and_holds_guards() {
        let (state, _dir) = test_state().await;
        let order_lock = Arc::new(Mutex::new(()));
        let (pending, late_tx) = test_pending(&state, Arc::clone(&order_lock));

        drop(pending);
        tokio::task::yield_now().await;

        assert!(
            order_lock.try_lock().is_err(),
            "deferred guard must stay held until late_parts completes"
        );
        assert!(
            !late_tx.is_closed(),
            "late_parts receiver must stay open in spawned task"
        );

        let _ = late_tx.send(test_response());
        for _ in 0..20 {
            if order_lock.try_lock().is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("deferred guard was not released after late_parts completed");
    }

    #[tokio::test]
    async fn cancelling_pending_write_finish_spawns_late_parts_and_holds_guards() {
        let (state, _dir) = test_state().await;
        let order_lock = Arc::new(Mutex::new(()));
        let (pending, late_tx) = test_pending(&state, Arc::clone(&order_lock));

        let timed_out =
            tokio::time::timeout(Duration::from_millis(10), pending.finish(&state)).await;
        assert!(timed_out.is_err(), "finish should time out while waiting");
        tokio::task::yield_now().await;

        assert!(
            order_lock.try_lock().is_err(),
            "deferred guard must stay held after finish is cancelled"
        );
        assert!(
            !late_tx.is_closed(),
            "late_parts receiver must stay open after finish is cancelled"
        );

        let _ = late_tx.send(test_response());
        for _ in 0..20 {
            if order_lock.try_lock().is_ok() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("deferred guard was not released after late_parts completed");
    }
}
