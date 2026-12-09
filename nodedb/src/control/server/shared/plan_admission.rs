// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral statement setup: plan, authorize, extract implicit edges,
//! resolve materialized-sum targets, authorize again, and admit the descriptor
//! leases — as ONE retried unit.
//!
//! Planning reads the catalog and records a descriptor version; the lease that
//! pins that version is only acquired afterwards. A descriptor drain that starts
//! between those two steps fails the acquisition, so both must live inside the
//! same retried unit or the drain surfaces to the client as a hard error. The
//! acquisition fails closed before any lease is granted, so a retried attempt
//! never re-reads data it was not entitled to.
//!
//! Every step here is safe to re-run: planning is pure, the edge-bearing catalog
//! flag is a read-then-conditional-write, endpoint surrogates resolve
//! get-or-create against a stable key, and a failed admission rolls its own
//! refcounts back before returning.

use std::sync::Arc;

use nodedb_physical::physical_task::PhysicalTask;

use crate::control::planner::context::{PlanSecurityContext, QueryContext};
use crate::control::planner::descriptor_set::DescriptorVersionSet;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::response_shape::schema::OutputSchema;
use crate::control::server::shared::authorization::{
    AuthorizationRequirement, authorize_task_set, plan_requirements,
    requirements::relation_grant_name,
};
use crate::control::server::shared::check_constraint::{RequestChecks, enforce_request_checks};
use crate::control::server::shared::retry::{DrainWait, retry_on_schema_change};
use crate::control::state::SharedState;
use crate::types::TraceId;

/// Everything a statement needs before dispatch can begin.
pub struct PlanAdmission {
    /// The planned task list, including any appended implicit-edge tasks.
    /// The caller clone-checks and authorizes each task itself, immediately
    /// before dispatch, via `shared::clone_write::intercept_and_authorize` —
    /// this set is NOT pre-authorized, so a batch-authorize-then-loop will
    /// retarget before the clone check.
    pub tasks: Vec<PhysicalTask>,
    /// Output schema for the planned statement.
    pub output_schema: OutputSchema,
    /// Descriptor versions this statement was planned against.
    pub versions: DescriptorVersionSet,
    /// Descriptor lease holds; must stay alive for the whole execution.
    pub lease_scope: crate::control::lease::QueryLeaseScope,
    /// Read-set entries covering the row images every CROSS-SHARD
    /// materialized-sum balance in `tasks` was settled from.
    ///
    /// The caller must union these into the read-set it dispatches with. They
    /// are what makes the Calvin OCC check abort the statement — before any row
    /// moves — when the images a shipped balance was folded from have been
    /// written since. Empty for every statement that settled no cross-shard
    /// balance, which is every statement on a collection with no binding.
    pub sum_target_reads: Vec<crate::control::server::shared::session::read_set::ReadSetEntry>,
}

/// Inputs for [`plan_authorize_and_admit`].
pub struct PlanAdmissionRequest<'a> {
    pub state: &'a Arc<SharedState>,
    pub query_ctx: &'a QueryContext,
    /// The resolved, request-scoped auth contract: identity, enriched
    /// `AuthContext`, tenant, and database all bundled and guaranteed to
    /// agree with each other. See [`RequestAuthScope`].
    pub scope: &'a RequestAuthScope<'a>,
    /// SQL with any per-query `ON DENY` override already stripped. A DML
    /// `RETURNING` clause stays in the text: admission splits it off and
    /// plans it.
    pub sql: &'a str,
    pub trace_id: TraceId,
}

/// Plan `sql`, authorize it, expand implicit graph edges, authorize the expanded
/// set, and acquire the descriptor leases — retrying the whole unit while a
/// descriptor drain is in flight.
///
/// For a transport with no transaction block: every derived read sees
/// committed base only. A session transport uses
/// [`plan_authorize_and_admit_in_txn`].
pub async fn plan_authorize_and_admit(
    request: PlanAdmissionRequest<'_>,
) -> crate::Result<PlanAdmission> {
    plan_authorize_and_admit_in_txn(request, None).await
}

/// [`plan_authorize_and_admit`] for a statement that runs in the open
/// transaction `read_txn`, `None` outside a transaction block.
///
/// The derived writes read their source rows through that transaction's
/// staging overlay. A materialized-sum balance or a period lock then derives
/// from the rows as this transaction sees them, including the rows its earlier
/// statements staged.
pub async fn plan_authorize_and_admit_in_txn(
    request: PlanAdmissionRequest<'_>,
    read_txn: Option<crate::types::TxnId>,
) -> crate::Result<PlanAdmission> {
    // CHECK constraints and enum labels of every statement, before planning.
    // pgwire checks per statement in its own route and does not come here.
    enforce_request_checks(
        &RequestChecks {
            state: request.state,
            identity: request.scope.identity(),
            tenant_id: request.scope.tenant_id(),
            database_id: request.scope.database_id(),
            auth: request.scope.auth(),
            txn_id: read_txn,
        },
        request.sql,
    )
    .await?;
    let request = &request;
    retry_on_schema_change(DrainWait::of_statement(request.state), move || {
        plan_authorize_and_admit_once(request, read_txn)
    })
    .await
}

/// One attempt of the setup unit. Split out so the retry closure stays a plain
/// re-invocation with no partial state carried between attempts.
async fn plan_authorize_and_admit_once(
    request: &PlanAdmissionRequest<'_>,
    read_txn: Option<crate::types::TxnId>,
) -> crate::Result<PlanAdmission> {
    let state = request.state;
    let query_ctx = request.query_ctx;
    let identity = request.scope.identity();
    let auth_ctx = request.scope.auth();
    let sql = request.sql;
    let tenant_id = request.scope.tenant_id();
    let database_id = request.scope.database_id();
    let trace_id = request.trace_id;

    // Re-read per attempt: a retry must plan against the catalog and permission
    // state as they are NOW, not as they were when the drained attempt started.
    let (mut tasks, output_schema, versions) = {
        crate::control::security::auth_fence::admit_permission_view(state, tenant_id).await?;
        let security = PlanSecurityContext {
            identity,
            auth: auth_ctx,
            rls_store: &state.rls,
            redaction_store: &state.redaction,
            permissions: &state.permissions,
            roles: &state.roles,
            permission_tree: crate::control::planner::context::PermissionTreeSource::Live(
                &state.permission_cache,
            ),
        };
        let (tasks, output_schema, versions, _cache_eligibility) = query_ctx
            .plan_sql_with_rls_and_versions(sql, tenant_id, database_id, &security)
            .await?;
        (tasks, output_schema, versions)
    };

    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));

    // Implicit-edge extraction marks catalog state and allocates surrogates, so
    // the originally planned tasks must clear authorization before it runs.
    let _preauthorized_tasks =
        authorize_task_set(identity, &tasks, &state.permissions, &state.roles, &emitter)?;

    if query_ctx.read_only_transaction()
        && let Some(statement) = tasks.iter().find_map(|task| {
            crate::control::server::shared::write_admission::plan_write_command(&task.plan)
        })
    {
        return Err(crate::Error::ReadOnlyTransaction {
            statement: statement.to_owned(),
        });
    }
    enforce_plan_status_guards(state, identity, auth_ctx, &tasks)?;

    let sum_target_reads = append_derived_tasks(
        state,
        &mut tasks,
        tenant_id,
        database_id,
        read_txn,
        trace_id,
    )
    .await?;

    // Deliberate gate: proves the final task set is authorizable before a
    // descriptor lease is acquired. The caller re-derives the capability per
    // task through the clone-check gate, immediately before each dispatch.
    let _authorized_tasks =
        authorize_task_set(identity, &tasks, &state.permissions, &state.roles, &emitter)?;
    enforce_plan_status_guards(state, identity, auth_ctx, &tasks)?;

    // Admission follows authorization so a denied statement never consumes a
    // descriptor lease.
    let lease_scope = state.acquire_plan_lease_scope(&versions).await?;

    Ok(PlanAdmission {
        tasks,
        output_schema,
        versions,
        lease_scope,
        sum_target_reads,
    })
}

/// The write effects a planned statement implies beyond its own tasks:
/// implicit graph edges, materialized-sum targets and their cross-shard
/// balance moves, and period-lock reference rows. Every statement that
/// writes runs this after planning, so a derived write is never skipped.
///
/// Returns the read-set entries covering the images every cross-shard
/// balance was settled from. The caller unions them into its read set.
///
/// `read_txn` is the open transaction the statement runs in, `None` outside a
/// transaction block. Each derived write reads its source rows through that
/// transaction's staging overlay.
pub async fn append_derived_tasks(
    state: &SharedState,
    tasks: &mut Vec<PhysicalTask>,
    tenant_id: crate::types::TenantId,
    database_id: crate::types::DatabaseId,
    read_txn: Option<crate::types::TxnId>,
    trace_id: TraceId,
) -> crate::Result<Vec<crate::control::server::shared::session::read_set::ReadSetEntry>> {
    crate::control::planner::implicit_edges::append_implicit_edge_tasks(
        state,
        tasks,
        tenant_id,
        database_id,
        trace_id,
    )
    .await?;
    append_sum_and_period_targets(state, tasks, tenant_id, database_id, read_txn, trace_id).await
}

/// Resolve every write's materialized-sum targets, append one
/// `ApplyBalanceDelta` task per cross-shard balance, and resolve every
/// write's period-lock reference row.
///
/// A plain statement runs this through [`append_derived_tasks`]. The
/// in-transaction expanders run it on the point writes they emit. So every
/// write that moves a sum source ships its cross-shard balance on a task
/// homed on the target's vShard.
///
/// Returns the read-set entries covering the images every cross-shard
/// balance was settled from. The caller unions them into its read set.
///
/// `read_txn` is the open transaction the statement runs in, `None` outside a
/// transaction block. Each source read goes through that transaction's
/// staging overlay.
pub async fn append_sum_and_period_targets(
    state: &SharedState,
    tasks: &mut Vec<PhysicalTask>,
    tenant_id: crate::types::TenantId,
    database_id: crate::types::DatabaseId,
    read_txn: Option<crate::types::TxnId>,
    trace_id: TraceId,
) -> crate::Result<Vec<crate::control::server::shared::session::read_set::ReadSetEntry>> {
    let sum_target_reads =
        crate::control::planner::materialized_sum::resolve_materialized_sum_targets(
            state,
            tasks,
            tenant_id,
            database_id,
            read_txn,
            trace_id,
        )
        .await?;

    // Follows the resolution: it consumes the surrogates that pass bound, and
    // issues no lookup of its own.
    crate::control::planner::materialized_sum::append_cross_shard_balance_tasks(
        state,
        tasks,
        tenant_id,
        database_id,
    )?;

    // Resolves each write's period-lock reference row into the same slot the
    // materialized-sum resolution above populated — see
    // `period_lock::resolve_period_lock_targets`.
    crate::control::planner::period_lock::resolve_period_lock_targets(
        state,
        tasks,
        tenant_id,
        database_id,
        read_txn,
        trace_id,
    )
    .await?;
    Ok(sum_target_reads)
}

/// Enforce account write-status and restricted collection-scope guards on `tasks`.
fn enforce_plan_status_guards(
    state: &SharedState,
    identity: &crate::control::security::identity::AuthenticatedIdentity,
    auth_ctx: &crate::control::security::auth_context::AuthContext,
    tasks: &[PhysicalTask],
) -> crate::Result<()> {
    if identity.is_internal_service() {
        return Ok(());
    }
    let audit_source = if auth_ctx.session_id.is_empty() {
        "plan_admission"
    } else {
        auth_ctx.session_id.as_str()
    };
    if tasks.iter().any(|task| {
        crate::control::server::shared::write_admission::plan_write_command(&task.plan).is_some()
    }) {
        crate::control::server::session_auth::check_write_status(
            state,
            identity,
            auth_ctx,
            audit_source,
        )?;
    }
    for task in tasks {
        for requirement in plan_requirements(&task.plan) {
            if let AuthorizationRequirement::Collection {
                collection,
                permission,
            } = requirement
            {
                let grant_name =
                    relation_grant_name(task.database_id, &collection).map_err(|error| {
                        crate::Error::RejectedAuthz {
                            tenant_id: identity.tenant_id,
                            resource: format!("permission denied: {error}"),
                        }
                    })?;
                crate::control::server::session_auth::check_restricted_collection_access(
                    state,
                    identity,
                    auth_ctx,
                    audit_source,
                    grant_name,
                    permission,
                )?;
            }
        }
    }
    Ok(())
}
