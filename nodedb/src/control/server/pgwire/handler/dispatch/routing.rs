// SPDX-License-Identifier: BUSL-1.1

//! Per-task routing: the mirror read check, orchestrated DML, exchange
//! resolution, and the replicated-vs-local dispatch choice.

use std::sync::Arc;

use crate::bridge::envelope::Response;
use crate::control::cluster::linearizable_read::{StatementDeadline, confirm_linearizable_read};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::exchange::resolve::{
    DistributedReadCapture, Resolved, resolve_and_materialize,
};
use crate::control::server::exchange::{ReadRequester, ReadScope};
use crate::control::server::shared::write_admission::{check_mirror_read, plan_is_write};
use crate::types::TraceId;
use nodedb_physical::physical_task::PhysicalTask;

use super::super::core::NodeDbPgHandler;
use super::authorize::reject_unadmitted_crdt_apply;
use super::replicated::ReplicatedWrite;

impl NodeDbPgHandler {
    pub(super) async fn dispatch_task_inner(
        &self,
        mut task: PhysicalTask,
        user_id: Option<Arc<str>>,
        identity: &AuthenticatedIdentity,
        linearizable: bool,
        distributed_reads: &mut Vec<DistributedReadCapture>,
    ) -> crate::Result<Response> {
        use crate::control::security::identity::{Permission, required_permission};
        let perm = required_permission(&task.plan);

        // This path resolves Exchange reads before the dispatch capability gate
        // runs its mirror read check, so a read checks here first. Writes pass
        // the shared write gates below this method.
        if matches!(perm, Permission::Read) {
            check_mirror_read(&self.state, task.database_id)?;
        }

        if matches!(
            &task.plan,
            crate::bridge::envelope::PhysicalPlan::Document(
                nodedb_physical::physical_plan::DocumentOp::InsertSelect { .. }
                    | nodedb_physical::physical_plan::DocumentOp::Merge {
                        resolved_inserts: None,
                        ..
                    }
                    | nodedb_physical::physical_plan::DocumentOp::UpdateFromJoin {
                        source_rows: None,
                        ..
                    }
            )
        ) {
            return Err(crate::Error::Internal {
                detail: "autocommit INSERT ... SELECT / MERGE / UPDATE ... FROM must execute \
                         inside an implicit transaction"
                    .into(),
            });
        }

        // Clone-read must run first: resolving derived Exchange plans below
        // dispatches straight to the Data Plane, bypassing the clone check.
        if let Some(answer) = self
            .maybe_intercept_clone_read_early(&task, identity, perm, linearizable)
            .await?
        {
            *distributed_reads = answer.distributed_reads;
            return Ok(answer.response);
        }

        // Resolve derived Exchange plans before authorizing the dispatched task.
        let mut spill_guard = crate::control::server::exchange::PlanSpillGuard::new(Arc::clone(
            &self.state.spill_quota,
        ));
        let requester = ReadRequester::for_statement(identity);
        let scope = ReadScope {
            database_id: task.database_id,
            tenant_id: task.tenant_id,
            trace_id: TraceId::ZERO,
            txn_id: task.txn_id,
            linearizable,
            requester: Some(&requester),
            allow_local_spill: true,
        };
        match resolve_and_materialize(&self.state, identity, task.plan, scope).await? {
            Resolved::Gathered(resp, _watermarks, caps) => {
                *distributed_reads = caps;
                return Ok(resp);
            }
            Resolved::Plan(resolved_plan, caps) => {
                *distributed_reads = caps;
                let resolved_plan = *resolved_plan;
                spill_guard.collect_from_plan(&resolved_plan);
                task.plan = resolved_plan;
            }
            Resolved::Stream(stream) => {
                return crate::control::server::exchange::gather::stream_to_response(stream).await;
            }
        }

        // Array DDL proposes a replicated catalog entry; every node's
        // post-apply opens or drops the array on its cores.
        if crate::control::array_catalog::ddl::is_array_ddl(&task.plan) {
            let authorized = self.authorize_for_dispatch(identity, &task)?;
            return crate::control::array_catalog::ddl::run_authorized_array_ddl(
                &self.state,
                authorized,
            )
            .await;
        }

        reject_unadmitted_crdt_apply(&task.plan)?;
        let checked = self
            .intercept_and_authorize_for_dispatch(identity, task)
            .await?;
        let checked = match checked {
            crate::control::server::shared::clone_write::CloneCheckedOutcome::Handled(resp) => {
                return Ok(resp);
            }
            crate::control::server::shared::clone_write::CloneCheckedOutcome::Proceed(t) => t,
        };
        // A predicate write resolves after clone-write interception (so CoW
        // retargets/preconditions apply first) and while the writing identity is live.
        if checked.txn_id().is_none()
            && let Some(resolver) = crate::control::write_resolve::resolver_for_plan(checked.plan())
        {
            return crate::control::write_resolve::resolve_checked_write(
                &self.state,
                checked,
                resolver,
                TraceId::ZERO,
            )
            .await;
        }
        // The entry carries resolved rows: a timeseries ingest resolves here,
        // on the proposer, before the entry exists.
        let resolved = crate::control::write_resolve::resolve_for_log(
            &self.state,
            crate::control::write_resolve::WriteResolveContext {
                tenant_id: checked.tenant_id(),
                database_id: checked.database_id(),
                trace_id: crate::types::TraceId::ZERO,
            },
            checked.vshard_id(),
            checked.plan(),
        )
        .await?;
        if let Some(entry) = crate::control::wal_replication::to_replicated_entry(
            checked.tenant_id(),
            checked.database_id(),
            checked.vshard_id(),
            &crate::control::wal_replication::ReplicableWrite::decide_for_replication(
                resolved.as_ref().unwrap_or(checked.plan()),
            )?,
        )? {
            let async_proposer = self.state.async_raft_proposer()?;
            let (authorized, _lease) = checked.into_parts();
            // Every replica judges a role-guarded transition against the
            // writer's roles the entry carries.
            let entry = entry.with_user_roles(authorized.identity().role_names());
            return self
                .dispatch_replicated_write(ReplicatedWrite {
                    entry,
                    proposer: async_proposer,
                })
                .await;
        }
        // A read runs here when this node replicates its group (and leads it,
        // for a transaction's read: the staging overlay lives on the leader),
        // confirmed first. Otherwise it runs on the group's leader.
        if !plan_is_write(checked.plan()) {
            use crate::control::server::dispatch_utils::{
                ReadPlacement, owner_response, read_placement,
            };
            match read_placement(&self.state, checked.vshard_id(), checked.txn_id())? {
                ReadPlacement::Here(groups) => {
                    if linearizable {
                        let deadline = StatementDeadline::of_statement(&self.state);
                        confirm_linearizable_read(&self.state, &groups, deadline).await?;
                    }
                }
                ReadPlacement::Owner => {
                    let gateway = self.state.installed_gateway()?;
                    let ctx = crate::control::gateway::core::QueryContext {
                        tenant_id: checked.tenant_id(),
                        trace_id: TraceId::ZERO,
                        database_id: checked.database_id(),
                        txn_id: checked.txn_id(),
                        linearizable,
                    };
                    return owner_response(gateway.execute_outcome(&ctx, checked).await);
                }
            }
        }
        self.dispatch_local(checked, user_id).await
    }
}
