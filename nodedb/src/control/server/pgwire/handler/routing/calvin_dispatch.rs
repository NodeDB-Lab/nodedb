// SPDX-License-Identifier: BUSL-1.1

//! Calvin multi-shard distributed dispatch.
//!
//! Handles the strict multi-shard path via the Calvin sequencer, including
//! the OLLP-dependent-predicate variant that runs an optimistic pre-execution
//! scan before submitting the transaction.

use pgwire::api::results::Response;
use pgwire::error::{ErrorInfo, PgWireError, PgWireResult};

use crate::control::planner::calvin::{
    CrossShardTxnMode, TxnDispatchPosition, dispatch_authorized_dependent_edge_recon,
    dispatch_authorized_tasks_to_calvin, is_edge_recon_plan,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::sequence::SessionSequenceAccess;
use crate::control::server::response_shape::calvin_fold::{
    CalvinBatchFold, CalvinFoldCtx, CalvinFoldError, fold_calvin_batch,
};
use crate::control::server::response_shape::types::returning_command_verb_for_plans;
use crate::control::server::shared::calvin_metered_rows::calvin_metered_rows;
use crate::control::server::shared::metering::{PlanMeteringInfo, meter_dispatch};
use crate::control::server::shared::quota_admission::admit_quota_for_tasks;
use crate::control::server::shared::session::announced_returning::with_announced_returning;
use crate::control::server::shared::session::{SessionId, TransactionState};
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_task::PhysicalTask;

use super::super::super::types::{
    dml_fold_error_to_pg, error_to_pg, error_to_sqlstate, sqlstate_error,
};
use super::super::core::NodeDbPgHandler;

/// Meter one Calvin task once the batch has committed — Calvin applies the
/// whole batch atomically, so by the time responses are being shaped every
/// task in `tasks` has already committed.
///
/// `rows` is the count the task reads from the deposited reply. `None`
/// charges one unit.
fn meter_calvin_task(
    state: &crate::control::state::SharedState,
    scope: Option<&RequestAuthScope<'_>>,
    task: &PhysicalTask,
    rows: Option<u64>,
) {
    if let Some(scope) = scope {
        let info = PlanMeteringInfo::extract(&task.plan);
        meter_dispatch(state, scope, &info, rows);
    }
}

/// Resolve the scope the batch's tasks are metered against.
///
/// Resolved before the batch is submitted, so a scope error refuses the
/// statement instead of surfacing after the batch has committed. `None` when
/// metering is disabled.
fn resolve_calvin_metering_scope<'a>(
    state: &'a crate::control::state::SharedState,
    identity: &'a AuthenticatedIdentity,
    database_id: DatabaseId,
) -> PgWireResult<Option<RequestAuthScope<'a>>> {
    if !state.metering_config.enabled {
        return Ok(None);
    }
    RequestAuthScope::builder(identity, state.auth_stores())
        .with_session_database(Some(database_id))
        .build()
        .map(Some)
        .map_err(|e| error_to_pg(&e))
}

/// Refuse the batch when a covering scope's hard quota is spent, before it is
/// submitted. Calvin dispatches no task alone, so the dispatch loop's
/// per-task admission never runs for it. `scope` is `None` when metering is
/// disabled.
fn admit_calvin_quota(
    state: &crate::control::state::SharedState,
    scope: Option<&RequestAuthScope<'_>>,
    tasks: &[PhysicalTask],
) -> PgWireResult<()> {
    let Some(scope) = scope else {
        return Ok(());
    };
    admit_quota_for_tasks(state, scope, tasks).map_err(|e| sqlstate_error("53400", &e.to_string()))
}

/// Who issued the statement and how its rows must be encoded back.
///
/// Bundled because these are the connection's identity and result contract,
/// not parameters of the dispatch: they are looked up together at the call
/// site and travel unchanged through every branch below.
pub(super) struct CalvinDispatchSession<'a> {
    pub identity: &'a AuthenticatedIdentity,
    pub session_id: SessionId,
    pub result_formats: &'a pgwire::api::portal::Format,
    /// The statement's announced output columns, when it announced any.
    pub projection: Option<&'a crate::control::server::response_shape::schema::OutputSchema>,
}

impl NodeDbPgHandler {
    /// Drive Calvin strict multi-shard dispatch for the given task set. It
    /// also commits a statement on one vShard that holds settlement reads, an
    /// implicit-edge predicate, or a `RETURNING` list that can fail.
    ///
    /// Returns the response vec on success: the statement's RETURNING rows
    /// (if any) and its one command tag. The caller returns this immediately
    /// — Calvin tasks do not go through the per-task dispatch loop.
    pub(super) async fn dispatch_calvin_multishard(
        &self,
        tasks: Vec<PhysicalTask>,
        tenant_id: TenantId,
        session: CalvinDispatchSession<'_>,
        reads: &[crate::control::server::shared::session::read_set::ReadSetEntry],
        matched_recon: Option<DatabaseId>,
    ) -> PgWireResult<Vec<Response>> {
        let CalvinDispatchSession {
            identity,
            session_id,
            result_formats,
            projection,
        } = session;
        // Every caller commits the statement atomically. A best-effort
        // session reaches here only with a `RETURNING` list that can fail,
        // which needs the vote, or with one vShard, where the mode decides
        // nothing.
        let cross_shard_mode = CrossShardTxnMode::Strict;
        let tx_state = self.sessions.transaction_state(session_id);
        let database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);

        // A dependent predicate, or a TRUNCATE, takes the edge recon path. The
        // recon gate names the database of the task it approved, and the
        // dispatch runs under that one.
        let recon_database = recon_database_of(matched_recon, &tasks);

        // Static (non-OLLP) Calvin path: build the TxClass and route the
        // submit-and-await to the SEQUENCER-GROUP leader via
        // `submit_calvin_routed`. Only the sequencer leader's service
        // assigns and only its registry receives the replicated completion ack,
        // so a submit to the LOCAL inbox on a non-leader coordinator never
        // completes. Routing serves cross-shard document writes from any
        // coordinator.
        //
        // The OLLP (dependent-predicate) path below is COORDINATOR-OWNED: this
        // handler runs `run_dependent_with_retry`, which owns the
        // submit → await-assignment → await-completion loop and, on a post-exec
        // predicate-drift mismatch, runs a FRESH pre-execution reconnaissance
        // before resubmitting (the scheduler releases the aborted attempt's
        // locks and only signals the mismatch back — it never re-submits a
        // stale prediction). The submit step ROUTES to the sequencer-group leader
        // via `submit_calvin_routed_assign` (returning the leader-assigned
        // assignment) while the completion is awaited on this coordinator's local
        // registry, which receives the replicated completion ack on every
        // sequencer-group member. This makes the dependent path complete from a
        // non-leader coordinator, unifying single-node and cross-node into one
        // path, while still passing through this node's circuit-breaker / budget
        // gate.
        if recon_database.is_none() {
            // Static (non-OLLP) path: delegate to the protocol-neutral
            // `dispatch_authorized_tasks_to_calvin` helper, supplying the session-derived
            // inputs (cross-shard mode, in-block state) it needs as parameters.
            // The helper classifies, rejects cross-shard writes inside an
            // explicit transaction block, builds the static TxClass, and routes
            // the SINGLE submit-and-await to the sequencer leader. On success
            // every task's outcome folds into the statement's one response.
            // A cross-shard span in a single statement executed mid-block cannot
            // be buffered atomically, so it rejects; an autocommit statement
            // proceeds. (The COMMIT flush of a buffered block routes through the
            // neutral commit orchestrator, not this per-statement path.)
            let position = if tx_state == TransactionState::InBlock {
                TxnDispatchPosition::MidBlockStatement
            } else {
                TxnDispatchPosition::Autocommit
            };
            let metering_scope = resolve_calvin_metering_scope(&self.state, identity, database_id)?;
            admit_calvin_quota(&self.state, metering_scope.as_ref(), &tasks)?;
            let authorized = self.authorize_tasks(identity, &tasks)?;
            let apply_resp = with_announced_returning(
                projection,
                dispatch_authorized_tasks_to_calvin(
                    &self.state,
                    authorized,
                    tenant_id,
                    cross_shard_mode,
                    position,
                    reads,
                    None,
                ),
            )
            .await
            .map_err(|e| {
                let (severity, code, message) = error_to_sqlstate(&e);
                PgWireError::UserError(Box::new(ErrorInfo::new(
                    severity.to_owned(),
                    code.to_owned(),
                    message,
                )))
            })?;

            return self.shape_calvin_batch(
                &tasks,
                apply_resp.as_ref(),
                CalvinBatchShaping {
                    metering_scope,
                    result_formats,
                    tenant_id,
                    database_id,
                    session_id,
                    projection,
                    no_op: false,
                },
            );
        }

        // OLLP path: delegate the full reconnaissance + atomic-submit + drift-
        // retry orchestration to the protocol-neutral
        // `dispatch_dependent_edge_recon`. The recon database is guaranteed
        // present (the static path returned early above); it is the recon
        // scan's database. On `Ok` the batch shapes the SAME way as
        // the static path; on `Err` the typed `crate::Error` maps through the
        // pgwire error→SQLSTATE path.
        let database_id = recon_database.ok_or_else(|| {
            // Unreachable: the static (non-dependent) path returns early
            // above. Surface a typed error rather than panicking if the
            // invariant is ever broken by a future refactor.
            PgWireError::UserError(Box::new(ErrorInfo::new(
                "ERROR".to_owned(),
                nodedb_types::error::sqlstate::INTERNAL_ERROR.to_owned(),
                "internal: static Calvin path reached the OLLP dispatch branch".to_owned(),
            )))
        })?;

        // Run the recon/OLLP dispatch, which drains this coordinator's sidecar
        // and returns the applied Data-Plane Response for the RETURNING doc
        // write (if any). `tasks` is cloned into the recon call so the original
        // list survives to shape the per-task responses afterwards: a RETURNING
        // task emits its rows, every other task its command tag.
        let metering_scope = resolve_calvin_metering_scope(&self.state, identity, database_id)?;
        admit_calvin_quota(&self.state, metering_scope.as_ref(), &tasks)?;
        let authorized = self.authorize_tasks(identity, &tasks)?;
        let outcome = with_announced_returning(
            projection,
            dispatch_authorized_dependent_edge_recon(
                &self.state,
                authorized,
                identity,
                tenant_id,
                database_id,
                reads,
            ),
        )
        .await
        .map_err(|e| {
            let (severity, code, message) = error_to_sqlstate(&e);
            PgWireError::UserError(Box::new(ErrorInfo::new(
                severity.to_owned(),
                code.to_owned(),
                message,
            )))
        })?;

        self.shape_calvin_batch(
            &tasks,
            outcome.apply_result.as_ref(),
            CalvinBatchShaping {
                metering_scope,
                result_formats,
                tenant_id,
                database_id,
                session_id,
                projection,
                no_op: outcome.tasks_dispatched == 0 && outcome.apply_result.is_none(),
            },
        )
    }

    /// Shape a completed Calvin batch into the statement's responses: its
    /// RETURNING rows, when a task carried them, then its one command tag.
    /// The fold itself is protocol-neutral (`response_shape::calvin_fold`), so
    /// native answers the same rows and count for the same batch.
    fn shape_calvin_batch(
        &self,
        tasks: &[PhysicalTask],
        apply_resp: Option<&crate::bridge::envelope::Response>,
        shaping: CalvinBatchShaping<'_>,
    ) -> PgWireResult<Vec<Response>> {
        let CalvinBatchShaping {
            metering_scope,
            result_formats,
            tenant_id,
            database_id,
            session_id,
            projection,
            no_op,
        } = shaping;
        // The session takes the sequence values the frozen RETURNING rows
        // drew, as the single-shard dispatch loop's evaluation records them,
        // in the database the writes ran in.
        let write_database = tasks.first().map_or(database_id, |task| task.database_id);
        let session = SessionSequenceAccess::for_session(
            &self.state,
            self.sessions.sequence_values(session_id),
            write_database,
            tenant_id,
        )
        .with_read_only(self.sessions.is_read_only_transaction(session_id));
        let plans: Vec<&crate::bridge::envelope::PhysicalPlan> =
            tasks.iter().map(|task| &task.plan).collect();
        let fold = fold_calvin_batch(
            &plans,
            apply_resp,
            &CalvinFoldCtx {
                session: &session,
                no_op,
            },
        )
        .map_err(|e| match e {
            CalvinFoldError::Verb(e) => dml_fold_error_to_pg(&e),
            CalvinFoldError::Shape(e) => error_to_pg(&e),
        })?;
        let metered = calvin_metered_rows(&plans, apply_resp);
        for (task, rows) in tasks.iter().zip(metered) {
            meter_calvin_task(&self.state, metering_scope.as_ref(), task, rows);
        }
        let returning_verb = returning_command_verb_for_plans(plans.iter().copied());
        let mut responses: Vec<Response> = Vec::with_capacity(2);
        // The statement answers one result set, as the per-task loop folds
        // its tasks' rows.
        let rows = CalvinBatchFold::one_result_set(fold.rows).map(|shaped| {
            crate::control::server::response_shape::frozen_answer::apply_announced_projection(
                shaped, projection,
            )
        });
        super::super::shape_encode::push_statement_tail(
            &mut responses,
            super::super::shape_encode::ReturningTail {
                rows,
                verb: returning_verb,
                projection,
                tag: fold.tag,
                result_formats,
                session_id,
                sessions: &self.sessions,
            },
        );
        Ok(responses)
    }
}

/// How a completed Calvin batch is shaped back to the client.
struct CalvinBatchShaping<'a> {
    /// The scope the batch's tasks are metered against, resolved before the
    /// batch was submitted. `None` when metering is disabled.
    metering_scope: Option<RequestAuthScope<'a>>,
    result_formats: &'a pgwire::api::portal::Format,
    tenant_id: TenantId,
    database_id: DatabaseId,
    /// The session that takes the sequence values the RETURNING rows drew.
    session_id: SessionId,
    /// Announced output columns/types for `RETURNING` projections.
    projection: Option<&'a crate::control::server::response_shape::schema::OutputSchema>,
    /// Whether the OLLP reconnaissance found no rows to write.
    no_op: bool,
}

/// The database the edge recon runs under: the one the recon gate approved,
/// or the first recon task's when the caller ran no gate.
fn recon_database_of(matched: Option<DatabaseId>, tasks: &[PhysicalTask]) -> Option<DatabaseId> {
    matched.or_else(|| {
        tasks
            .iter()
            .find(|t| is_edge_recon_plan(&t.plan))
            .map(|t| t.database_id)
    })
}

#[cfg(test)]
mod recon_database_tests {
    use super::*;
    use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
    use nodedb_physical::physical_task::PostSetOp;
    use nodedb_types::id::VShardId;
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, SystemTimeScope};

    fn bulk_delete(db: DatabaseId, name: &str) -> PhysicalTask {
        PhysicalTask {
            tenant_id: TenantId::new(1),
            vshard_id: VShardId::new(0),
            database_id: db,
            plan: PhysicalPlan::Document(DocumentOp::BulkDelete {
                collection: QualifiedCollection::new(db, name),
                filters: Vec::new(),
                returning: None,
                ollp_predicted_surrogates: None,
                ollp_predicted_edges: None,
                rls_filters: Vec::new(),
                rls_write_check: RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: Vec::new(),
                declared_primary_key: None,
                system_time: SystemTimeScope::Current,
            }),
            post_set_op: PostSetOp::None,
            txn_id: None,
        }
    }

    #[test]
    fn the_gate_database_wins_over_the_first_recon_task_of_a_mixed_batch() {
        let first = DatabaseId::new(1);
        let matched = DatabaseId::new(2);
        let tasks = vec![bulk_delete(first, "plain"), bulk_delete(matched, "edges")];
        assert_eq!(recon_database_of(Some(matched), &tasks), Some(matched));
        assert_eq!(recon_database_of(None, &tasks), Some(first));
        assert_eq!(recon_database_of(None, &[]), None);
    }
}
