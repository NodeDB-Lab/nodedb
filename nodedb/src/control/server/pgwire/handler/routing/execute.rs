// SPDX-License-Identifier: BUSL-1.1

//! Plan-and-dispatch entry points for SQL queries on the simple-query and
//! extended-query (prepared-statement) paths.
//!
//! The per-task dispatch loop these entry points hand off to lives in
//! [`super::dispatch_loop`].

use std::sync::Arc;

use pgwire::api::results::{Response, Tag};
use pgwire::error::{PgWireError, PgWireResult};

use crate::control::mirror::source::sync::{await_mirror_sync, sync_database_of};
use crate::control::planner::calvin::{DispatchClass, classify_dispatch};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::announced_returning::with_announced_returning;
use crate::control::server::shared::session::{SessionId, TransactionState};
use crate::control::server::shared::statement_exec::fallible_returning::returning_commits_through_calvin;
use crate::control::server::shared::statement_exec::{SeveralWrites, several_writes_route};
use crate::control::server::shared::write_admission::{
    all_writes_bufferable, plan_is_write, plan_write_command,
};
use crate::types::TenantId;

use super::super::core::NodeDbPgHandler;
use super::dispatch_loop::DispatchTaskContext;
use super::result_shaping::ResultShaping;
use super::setup_error::StatementSetupError;
use crate::control::server::shared::retry::{DrainWait, retry_on_schema_change};

impl NodeDbPgHandler {
    pub(super) async fn execute_planned_sql_inner(
        &self,
        identity: &AuthenticatedIdentity,
        sql: &str,
        tenant_id: TenantId,
        session_id: SessionId,
        params: &[nodedb_sql::ParamValue],
        shaping: ResultShaping<'_>,
    ) -> PgWireResult<Vec<Response>> {
        // Planning records the descriptor versions; the leases that pin them are
        // only acquired at the end of this block. A descriptor drain starting in
        // between fails the acquisition, so the whole setup — plan, authorize,
        // expand implicit edges, authorize again, admit — runs as ONE retried
        // unit under a single budget. Every step is safe to re-run: planning is
        // pure, the edge-bearing catalog flag is a read-then-conditional-write,
        // endpoint surrogates resolve get-or-create against a stable key, and a
        // failed admission rolls its own refcounts back.
        let edge_database_id = self
            .sessions
            .get_current_database(session_id)
            .unwrap_or(crate::types::DatabaseId::DEFAULT);
        let (tasks, output_schema, auth_ctx, plan_lease_scope, sum_target_reads) =
            retry_on_schema_change(DrainWait::of_statement(&self.state), move || async move {
                let (mut tasks, output_schema, versions, auth_ctx) = self
                    .plan_statement_to_tasks(identity, sql, tenant_id, session_id, params)
                    .await?;

                // Extraction marks catalog state and allocates surrogates.
                // Authorize the original planned tasks before it can perform
                // either side effect.
                let _preauthorized_tasks = self
                    .authorize_tasks(identity, &tasks)
                    .map_err(StatementSetupError::from)?;

                if self.sessions.is_read_only_transaction(session_id)
                    && let Some(statement) =
                        tasks.iter().find_map(|task| plan_write_command(&task.plan))
                {
                    return Err(StatementSetupError::from(
                        crate::Error::ReadOnlyTransaction {
                            statement: statement.to_owned(),
                        },
                    ));
                }

                // Implicit graph-edge extraction: a schemaless document carrying
                // `_from`/`_to` is mirrored as a `GraphOp::EdgePut` task, homed
                // and surrogate-resolved per endpoint so it routes through the
                // same classify/Calvin/single-shard path as an explicit edge.
                crate::control::planner::implicit_edges::append_implicit_edge_tasks(
                    &self.state,
                    &mut tasks,
                    tenant_id,
                    edge_database_id,
                    crate::types::TraceId::ZERO,
                )
                .await
                .map_err(StatementSetupError::from)?;

                // Materialized-sum target rows are resolved here for the same
                // reason: the PK→surrogate map lives in the catalog redb, which
                // is Control-Plane state.
                // The entries cover the row images every cross-shard balance
                // this pass settled was folded from; they travel on the
                // dispatch read-set so Calvin's OCC check aborts rather than
                // committing a total folded from an image that has moved.
                // The source rows are read through the open transaction's
                // staging overlay, so they include its earlier statements.
                let read_txn = self.sessions.tx_id(session_id);
                let sum_target_reads =
                    crate::control::planner::materialized_sum::resolve_materialized_sum_targets(
                        &self.state,
                        &mut tasks,
                        tenant_id,
                        edge_database_id,
                        read_txn,
                        crate::types::TraceId::ZERO,
                    )
                    .await
                    .map_err(StatementSetupError::from)?;

                // A target that does not share the source's vShard cannot ride
                // the source write's transaction, so its balance is appended as
                // its own task, homed on the target — the classifier then
                // dual-homes the pair through Calvin.
                crate::control::planner::materialized_sum::append_cross_shard_balance_tasks(
                    &self.state,
                    &mut tasks,
                    tenant_id,
                    edge_database_id,
                )
                .map_err(StatementSetupError::from)?;

                // Period-lock reference rows are resolved here for the same
                // reason as the materialized-sum targets right above, into the
                // same plan slot.
                crate::control::planner::period_lock::resolve_period_lock_targets(
                    &self.state,
                    &mut tasks,
                    tenant_id,
                    edge_database_id,
                    read_txn,
                    crate::types::TraceId::ZERO,
                )
                .await
                .map_err(StatementSetupError::from)?;

                // The final task set must be authorized before any clone
                // interception, orchestration, staging, or dispatch path can
                // observe it. Descriptor admission follows this check so an
                // implicit-edge denial consumes no descriptor lease.
                let _authorized_tasks = self
                    .authorize_tasks(identity, &tasks)
                    .map_err(StatementSetupError::from)?;
                let plan_lease_scope = self
                    .state
                    .acquire_plan_lease_scope(&versions)
                    .await
                    .map_err(StatementSetupError::from)?;

                Ok::<_, StatementSetupError>((
                    tasks,
                    output_schema,
                    auth_ctx,
                    plan_lease_scope,
                    sum_target_reads,
                ))
            })
            .await
            .map_err(PgWireError::from)?;
        let plan_lease_scope = Arc::new(plan_lease_scope);

        // A statement admitted under a lease this node then loses ends with a
        // retryable error. A read is cancelled mid-flight. A write is checked
        // only before dispatch: cancelling a proposed write will leave its
        // outcome unknown to the client.
        if let Err(revoked) = plan_lease_scope.check_not_revoked() {
            return Err(sql_error(&revoked));
        }
        let read_only = tasks.iter().all(|task| !plan_is_write(&task.plan));
        // A statement in a block waits at its COMMIT.
        let sync_database =
            if self.sessions.transaction_state(session_id) == TransactionState::InBlock {
                None
            } else {
                sync_database_of(&self.state, &tasks)
            };
        let guard_scope = Arc::clone(&plan_lease_scope);
        let body = async {
            if tasks.is_empty() {
                return Ok(vec![Response::Execution(Tag::new("OK"))]);
            }

            // An externally-supplied prepared-statement schema (from the Describe
            // phase) names the columns; otherwise the planner's fresh output
            // schema for this statement does. The Control-Plane computed list is
            // known only to this statement's plan, so it rides along under the
            // Describe-phase columns: the shaper evaluates it before those
            // columns project, and a computed alias never renders as NULL.
            //
            // A Describe-phase column reads the cell of the same position in
            // this statement's own schema. A column name derives from the
            // item text, which a bound parameter rewrites (`SELECT $1 + 1`
            // planned with NULL at Describe and with 5 here), so the
            // Describe-phase key need not be the key this plan writes. The
            // Describe-phase name and type stay what the client was told.
            let effective_schema_owned = match shaping.projection {
                Some(described) => crate::control::server::response_shape::schema::OutputSchema {
                    columns: keyed_by_position(&described.columns, &output_schema),
                    is_star: described.is_star,
                    star: described.star.clone(),
                    cp_computed: output_schema.cp_computed,
                    declared_key: output_schema.declared_key,
                },
                None => output_schema,
            };
            let effective_schema = Some(&effective_schema_owned);

            // The statement is planned. Every route below runs after this gate.
            #[cfg(feature = "failpoints")]
            crate::control::fail_gate::before_route(self.state.node_id).await;

            // A statement outside a transaction block whose writes fire a
            // BEFORE, INSTEAD OF or SYNC AFTER body, an INSERT ... SELECT, a
            // MERGE into an edge-bearing collection, an UPDATE ... FROM or
            // MERGE into the source of a cross-shard materialized sum, or one
            // of those whose RETURNING list can fail, runs in an implicit
            // transaction, ahead of every autocommit route: its writes stage on
            // their vShards' leaders and commit together at its end. A list's
            // fallibility reads the announced columns.
            let tx_state = self.sessions.transaction_state(session_id);
            // An autocommit statement of several writes commits them as one,
            // ahead of the gateway gate: a forward applies its tasks one by
            // one, each its own commit.
            let several_writes = if tx_state == TransactionState::InBlock {
                None
            } else {
                several_writes_route(
                    &self.state,
                    &tasks,
                    self.sessions.cross_shard_txn_mode(session_id),
                )
            };
            if tx_state != TransactionState::InBlock
                && (several_writes == Some(SeveralWrites::ImplicitTxn)
                    || with_announced_returning(effective_schema, async {
                        crate::control::server::shared::txn_route::statement_needs_implicit_txn(
                            &self.state,
                            &tasks,
                        )
                    })
                    .await
                    .map_err(|error| sql_error(&error))?)
            {
                if !all_writes_bufferable(&tasks) {
                    return Err(sql_error(
                        &crate::control::server::shared::txn_route::unbufferable_joined_statement(),
                    ));
                }
                return self
                    .dispatch_task_loop_implicit(
                        tasks,
                        DispatchTaskContext {
                            plan_lease_scope: Arc::clone(&plan_lease_scope),
                            tenant_id,
                            identity,
                            auth_ctx: &auth_ctx,
                            session_id,
                            shaping: ResultShaping {
                                projection: effective_schema,
                                formats: shaping.formats,
                            },
                            sum_target_reads,
                        },
                    )
                    .await;
            }

            // Implicit-edge dependent predicates must be preempted onto the
            // OLLP/Calvin path before gateway forwarding or ordinary dispatch.
            if let Some(responses) = self
                .maybe_dispatch_implicit_edge_recon(
                    &tasks,
                    tenant_id,
                    super::calvin_dispatch::CalvinDispatchSession {
                        identity,
                        session_id,
                        result_formats: shaping.formats,
                        projection: effective_schema,
                    },
                    &sum_target_reads,
                )
                .await?
            {
                return Ok(responses);
            }

            // The direct path evaluates `RETURNING` after its write is stored.
            // An autocommit list that can fail commits as one Calvin
            // transaction on any vShard count, ahead of the gateway gate: its
            // participant evaluates the list before it votes, so an error
            // stores nothing. A predicate write takes the recon coordinator.
            // Several writes commit there too, as one transaction.
            if tx_state != TransactionState::InBlock
                && (several_writes == Some(SeveralWrites::Calvin)
                    || with_announced_returning(effective_schema, async {
                        returning_commits_through_calvin(&self.state, tenant_id, &tasks)
                    })
                    .await)
            {
                return self
                    .dispatch_calvin_multishard(
                        tasks,
                        tenant_id,
                        super::calvin_dispatch::CalvinDispatchSession {
                            identity,
                            session_id,
                            result_formats: shaping.formats,
                            projection: effective_schema,
                        },
                        &sum_target_reads,
                        None,
                    )
                    .await;
            }

            let cross_shard_period_lock =
                crate::control::planner::period_lock::has_cross_shard_period_lock(
                    &self.state,
                    &tasks,
                )
                .map_err(|error| sql_error(&error))?;

            // Read once, ahead of the gateway gate: an in-block write must never
            // forward here, or it applies durably outside the transaction. A
            // settled statement or cross-shard period lock commits through Calvin
            // below: a forward applies its tasks one by one and checks no read.
            if tx_state != TransactionState::InBlock
                && !cross_shard_period_lock
                && !crate::control::planner::calvin::ships_balance_delta(&tasks, &sum_target_reads)
                && let Some(responses) = self
                    .maybe_dispatch_tasks_via_gateway(
                        &tasks,
                        identity,
                        tenant_id,
                        session_id,
                        ResultShaping {
                            projection: effective_schema,
                            formats: shaping.formats,
                        },
                        &auth_ctx,
                    )
                    .await?
            {
                return Ok(responses);
            }

            // Autocommit statement routing: the only reads to widen with are the
            // ones the materialized-sum settlement stamped on the source rows its
            // shipped balances were folded from.
            let sum_read_vshards =
                match crate::control::planner::calvin::read_vshards_of(&sum_target_reads) {
                    Ok(vshards) => vshards,
                    Err(error) => return Err(sql_error(&error)),
                };
            let writes_clone =
                crate::control::server::shared::statement_exec::writes_unmaterialized_clone(
                    &self.state,
                    &tasks,
                );
            match classify_dispatch(&tasks, &sum_read_vshards) {
                DispatchClass::SingleShard { .. } => {
                    // A single-shard dependent-predicate write (e.g. `DELETE ...
                    // WHERE <non-pk>`) doesn't need OLLP/Calvin: one shard is one
                    // Raft group, so the normal replicated-write dispatch path
                    // applies it deterministically. Edge-bearing dependent
                    // predicates are already preempted onto Calvin above; only
                    // genuine multi-shard bulk writes need OLLP. Fall through.
                    //
                    // A zero-net settlement is the exception: it ships no task,
                    // and only Calvin checks its reads. Unmaterialized clone
                    // writes stay off static Calvin so `clone_write` runs.
                    if tx_state != TransactionState::InBlock
                        && !writes_clone
                        && (!sum_target_reads.is_empty() || cross_shard_period_lock)
                    {
                        return self
                            .dispatch_calvin_multishard(
                                tasks,
                                tenant_id,
                                super::calvin_dispatch::CalvinDispatchSession {
                                    identity,
                                    session_id,
                                    result_formats: shaping.formats,
                                    projection: effective_schema,
                                },
                                &sum_target_reads,
                                None,
                            )
                            .await;
                    }
                }
                DispatchClass::MultiShard { .. } => {
                    // Dispatching to Calvin here will apply the statement durably
                    // at statement time, escaping the transaction buffer. Inside a
                    // block, fall through to the per-task staging gate when the gate
                    // can buffer every write — COMMIT then flushes the whole buffer
                    // through Calvin. Anything else is refused, never applied.
                    if tx_state == TransactionState::InBlock {
                        if !all_writes_bufferable(&tasks) {
                            return Err(sql_error(&crate::Error::CrossShardInExplicitTransaction));
                        }
                        // Bufferable: fall through to the staging gate below.
                    } else if !writes_clone {
                        let cross_shard_mode = self.sessions.cross_shard_txn_mode(session_id);
                        if cross_shard_mode
                            == crate::control::server::shared::session::cross_shard_mode::CrossShardTxnMode::Strict
                            || cross_shard_period_lock
                        {
                            return self
                                .dispatch_calvin_multishard(
                                    tasks,
                                    tenant_id,
                                    super::calvin_dispatch::CalvinDispatchSession {
                                        identity,
                                        session_id,
                                        result_formats: shaping.formats,
                                        projection: effective_schema,
                                    },
                                    &sum_target_reads,
                                    None,
                                )
                                .await;
                        }
                    }
                }
            }

            self.dispatch_task_loop(
                tasks,
                DispatchTaskContext {
                    plan_lease_scope: Arc::clone(&plan_lease_scope),
                    tenant_id,
                    identity,
                    auth_ctx: &auth_ctx,
                    session_id,
                    shaping: ResultShaping {
                        projection: effective_schema,
                        formats: shaping.formats,
                    },
                    sum_target_reads,
                },
            )
            .await
        };
        if read_only {
            match guard_scope.guard(body).await {
                Ok(result) => result,
                Err(revoked) => Err(sql_error(&revoked)),
            }
        } else {
            let responses = body.await?;
            if let Some(database) = sync_database {
                await_mirror_sync(&self.state, database)
                    .await
                    .map_err(|error| sql_error(&error))?;
            }
            Ok(responses)
        }
    }
}

/// The client-facing form of an engine error, DETAIL line included.
fn sql_error(error: &crate::Error) -> PgWireError {
    crate::control::server::pgwire::types::error_to_pg(error)
}

/// The Describe-phase `described` columns, each reading the lookup key of
/// the column at its position in this statement's `planned` schema.
///
/// The two schemas come from one statement, so they hold the same columns
/// in the same order. When either is a star or their lengths differ, the
/// Describe-phase keys stand.
fn keyed_by_position(
    described: &[crate::control::server::response_shape::schema::OutputColumn],
    planned: &crate::control::server::response_shape::schema::OutputSchema,
) -> Vec<crate::control::server::response_shape::schema::OutputColumn> {
    if planned.is_star || planned.columns.len() != described.len() {
        return described.to_vec();
    }
    described
        .iter()
        .zip(&planned.columns)
        .map(
            |(described, planned)| crate::control::server::response_shape::schema::OutputColumn {
                lookup_key: planned.lookup_key.clone(),
                ..described.clone()
            },
        )
        .collect()
}
