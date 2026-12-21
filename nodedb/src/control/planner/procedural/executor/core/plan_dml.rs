// SPDX-License-Identifier: BUSL-1.1

//! DML task planning and admission for [`StatementExecutor`].

use std::sync::Arc;

use nodedb_physical::physical_task::PhysicalTask;

use super::StatementExecutor;
use crate::control::lease::QueryLeaseScope;
use crate::control::planner::context::{
    PermissionTreeSource, PlanSecurityContext, QueryContext, SystemPlanSecurity,
};
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::auth_fence::admit_permission_view;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::authorization::authorize_task_set;
use crate::control::server::shared::plan_admission::append_derived_tasks;
use crate::control::server::shared::retry::{DrainWait, retry_on_schema_change};
use crate::control::server::shared::session::read_set::ReadSetEntry;
use crate::types::{TraceId, TxnId};

pub(super) struct PlannedDml {
    pub(super) tasks: Vec<PhysicalTask>,
    pub(super) planned: usize,
    pub(super) lease_scope: QueryLeaseScope,
    pub(super) sum_target_reads: Vec<ReadSetEntry>,
    pub(super) identity: crate::control::security::identity::AuthenticatedIdentity,
    pub(super) auth: crate::control::security::auth_context::AuthContext,
}

impl<'a> StatementExecutor<'a> {
    /// Plan, authorize (for scheduled jobs), derive writes, and acquire
    /// descriptor leases as one schema-change-retried unit.
    pub(super) async fn plan_dml_tasks(
        &self,
        ctx: &QueryContext,
        bound_sql: &str,
        read_txn: Option<TxnId>,
    ) -> crate::Result<PlannedDml> {
        let is_scheduled_job = matches!(self.body, Some(super::AtomicBody::ScheduledJob { .. }));

        if is_scheduled_job {
            let scope = RequestAuthScope::for_database(
                &self.identity,
                self.state.auth_stores(),
                self.database_id,
            )?;
            let scope = &scope;
            return retry_on_schema_change(
                DrainWait::of_statement(self.state),
                move || async move {
                    admit_permission_view(self.state, self.tenant_id).await?;
                    let security = PlanSecurityContext {
                        identity: &self.identity,
                        auth: scope.auth(),
                        rls_store: &self.state.rls,
                        redaction_store: &self.state.redaction,
                        permissions: &self.state.permissions,
                        roles: &self.state.roles,
                        permission_tree: PermissionTreeSource::Live(&self.state.permission_cache),
                    };
                    let (mut tasks, _output_schema, versions, _) = ctx
                        .plan_sql_with_rls_and_versions(
                            bound_sql,
                            self.tenant_id,
                            self.database_id,
                            &security,
                        )
                        .await?;
                    let emitter = ArcAuditEmitter(Arc::clone(&self.state.audit));
                    let _ = authorize_task_set(
                        &self.identity,
                        &tasks,
                        &self.state.permissions,
                        &self.state.roles,
                        &emitter,
                    )?;
                    let planned = tasks.len();
                    let sum_target_reads = append_derived_tasks(
                        self.state,
                        &mut tasks,
                        self.tenant_id,
                        self.database_id,
                        read_txn,
                        TraceId::ZERO,
                    )
                    .await?;
                    let lease_scope = self.state.acquire_plan_lease_scope(&versions).await?;
                    Ok(PlannedDml {
                        tasks,
                        planned,
                        lease_scope,
                        sum_target_reads,
                        identity: self.identity.clone(),
                        auth: scope.auth().clone(),
                    })
                },
            )
            .await;
        }

        // Stored-procedure and trigger bodies run SECURITY DEFINER under the
        // system context.
        let security = SystemPlanSecurity::new(self.tenant_id, "_system_procedure");
        let security = &security;
        retry_on_schema_change(DrainWait::of_statement(self.state), move || async move {
            let (mut tasks, _output_schema, versions, _) = ctx
                .plan_sql_with_rls_and_versions(
                    bound_sql,
                    self.tenant_id,
                    self.database_id,
                    &security.context(self.state),
                )
                .await?;
            let planned = tasks.len();
            let sum_target_reads = append_derived_tasks(
                self.state,
                &mut tasks,
                self.tenant_id,
                self.database_id,
                read_txn,
                TraceId::ZERO,
            )
            .await?;
            let lease_scope = self.state.acquire_plan_lease_scope(&versions).await?;
            let mut auth = security.auth().clone();
            auth.database_id = Some(self.database_id);
            Ok(PlannedDml {
                tasks,
                planned,
                lease_scope,
                sum_target_reads,
                identity: security.identity().clone(),
                auth,
            })
        })
        .await
    }
}
