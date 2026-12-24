// SPDX-License-Identifier: BUSL-1.1

//! Running one scheduled job's body as one transaction.

use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::core::{AtomicBody, StatementExecutor};
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::session_auth::resolve_live_owner_identity;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::types::ScheduleDef;

/// Execute a single scheduled job under a wall-clock `ExecutionBudget`.
///
/// `job_timeout_secs` bounds total statement-executor time for the job,
/// so a runaway body cannot hold `Arc<SharedState>` past the shutdown
/// deadline. Returns the duration in milliseconds on success.
pub(super) async fn execute_job(
    state: &SharedState,
    sched: &ScheduleDef,
    job_timeout_secs: u64,
) -> crate::Result<u64> {
    use crate::control::planner::procedural::executor::fuel::ExecutionBudget;

    let start = std::time::Instant::now();
    let identity = resolve_owner_identity(state, sched)?;

    // Pre-execution guard: reject unbounded `SELECT *` bodies before we
    // dispatch a single task, so the runtime byte ceiling isn't the only
    // thing standing between a careless schedule and hours of wasted
    // scanning.
    if let Err(msg) = super::body_guard::validate_scheduled_body(&sched.body_sql) {
        return Err(crate::Error::BadRequest {
            detail: format!("schedule '{}': {msg}", sched.name),
        });
    }

    let block = crate::control::planner::procedural::parse_block(&sched.body_sql).map_err(|e| {
        crate::Error::BadRequest {
            detail: format!("schedule '{}' body parse error: {e}", sched.name),
        }
    })?;

    // The body is one transaction, so a failed attempt applies nothing and
    // the retry below cannot repeat a part that already landed.
    let executor = StatementExecutor::with_source_in_database(
        state,
        identity.clone(),
        TenantId::new(sched.tenant_id),
        crate::types::DatabaseId::new(sched.database_id),
        0,
        crate::event::EventSource::User,
    )
    .with_atomic_body(AtomicBody::scheduled_job(&sched.name));
    let bindings = RowBindings::empty();
    // One budget for the whole job — retries consume the same wall-clock
    // and fuel pool as the first attempt so a runaway job can't double
    // its timeout by failing once.
    let mut budget = ExecutionBudget::new(100_000, job_timeout_secs)?;

    // A job runs with no cross-shard origin, so it holds no cross-node
    // write, and its `PUBLISH TO` messages commit in its redo record.
    match executor
        .execute_block_with_budget(&block, &bindings, &mut budget)
        .await
    {
        Ok(()) => {}
        Err(first_err) if repeats_on_retry(&first_err) => return Err(first_err),
        Err(first_err) => {
            tracing::warn!(
                schedule = %sched.name,
                error = %first_err,
                "scheduled job failed, retrying once (possible vShard migration)"
            );
            let retry_identity = resolve_owner_identity(state, sched)?;
            let retry_executor = StatementExecutor::with_source_in_database(
                state,
                retry_identity,
                TenantId::new(sched.tenant_id),
                DatabaseId::new(sched.database_id),
                0,
                crate::event::EventSource::User,
            )
            .with_atomic_body(AtomicBody::scheduled_job(&sched.name));
            retry_executor
                .execute_block_with_budget(&block, &bindings, &mut budget)
                .await?;
        }
    }

    Ok(start.elapsed().as_millis() as u64)
}

/// Whether a second attempt of the body meets the same error: a refused
/// authorization, a malformed statement, or a `RAISE EXCEPTION`.
fn repeats_on_retry(error: &crate::Error) -> bool {
    match error {
        crate::Error::RejectedAuthz { .. } | crate::Error::BadRequest { .. } => true,
        crate::Error::Ddl(ddl) => ddl.sqlstate == nodedb_types::error::sqlstate::RAISE_EXCEPTION,
        _ => false,
    }
}

/// Resolve the schedule owner's live identity from `state.credentials`.
///
/// Fails closed with `RejectedAuthz` if the owner does not exist, is inactive,
/// belongs to another tenant (unless superuser), or no longer holds
/// `superuser` or `tenant_admin` privileges. Preserves live `is_superuser`,
/// roles, and `accessible_databases` so RLS policies apply to `tenant_admin`
/// owners identically to direct queries.
fn resolve_owner_identity(
    state: &SharedState,
    sched: &ScheduleDef,
) -> crate::Result<AuthenticatedIdentity> {
    let sched_tenant = TenantId::new(sched.tenant_id);
    let subject = format!("schedule '{}'", sched.name);
    let identity =
        resolve_live_owner_identity(state, &sched.owner, sched_tenant, &subject, "scheduler")?;

    let has_schedule_privilege = identity.is_superuser()
        || identity.has_role(&Role::Superuser)
        || identity.has_role(&Role::TenantAdmin);
    if !has_schedule_privilege {
        return Err(crate::Error::RejectedAuthz {
            tenant_id: sched_tenant,
            resource: format!(
                "{subject} owner '{}' lacks superuser or tenant_admin role",
                sched.owner
            ),
        });
    }

    Ok(identity)
}

#[cfg(test)]
#[path = "job_run_tests.rs"]
mod tests;
