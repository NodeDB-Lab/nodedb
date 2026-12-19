// SPDX-License-Identifier: BUSL-1.1

//! Running one scheduled job's body as one transaction.

use crate::control::planner::procedural::executor::bindings::RowBindings;
use crate::control::planner::procedural::executor::core::{AtomicBody, StatementExecutor};
use crate::control::security::identity::{
    AuthMethod, AuthenticatedIdentity, CatalogPrincipal, Role,
};
use crate::control::security::session_identity::build_owner_database_set;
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
        Err(first_err @ (crate::Error::RejectedAuthz { .. } | crate::Error::BadRequest { .. })) => {
            return Err(first_err);
        }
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
    let deny = |reason: String| crate::Error::RejectedAuthz {
        tenant_id: sched_tenant,
        resource: reason,
    };

    let user = state
        .credentials
        .get_user_including_inactive(&sched.owner)
        .ok_or_else(|| {
            deny(format!(
                "schedule '{}' owner '{}' does not exist",
                sched.name, sched.owner
            ))
        })?;

    if !user.is_active {
        return Err(deny(format!(
            "schedule '{}' owner '{}' is inactive",
            sched.name, sched.owner
        )));
    }

    if !user.is_superuser && user.tenant_id.as_u64() != sched.tenant_id {
        return Err(deny(format!(
            "schedule '{}' owner '{}' does not belong to tenant {}",
            sched.name, sched.owner, sched.tenant_id
        )));
    }

    let has_schedule_privilege = user.is_superuser
        || user.roles.contains(&Role::Superuser)
        || user.roles.contains(&Role::TenantAdmin);
    if !has_schedule_privilege {
        return Err(deny(format!(
            "schedule '{}' owner '{}' lacks superuser or tenant_admin role",
            sched.name, sched.owner
        )));
    }

    let default_database =
        (user.default_database_id != 0).then(|| DatabaseId::new(user.default_database_id));
    let accessible_databases = build_owner_database_set(state, &user);

    let identity = AuthenticatedIdentity::from_catalog_principal(CatalogPrincipal {
        user_id: user.user_id,
        username: user.username,
        tenant_id: sched_tenant,
        auth_method: AuthMethod::Trust,
        roles: user.roles,
        is_superuser: user.is_superuser,
        default_database,
        accessible_databases,
    });
    // A job is a request from its owner. The lockdown and the ban list bind
    // it as they bind the owner's own session.
    crate::control::server::session_auth::check_lockdown(state, &identity, "scheduler")?;
    crate::control::server::session_auth::check_blacklist(state, &identity, "scheduler")?;
    Ok(identity)
}

#[cfg(test)]
mod tests {
    use super::super::types::{MissedPolicy, ScheduleScope};
    use super::*;
    use crate::control::security::identity::DatabaseSet;

    fn sample_schedule(owner: &str, tenant_id: u64, body_sql: &str) -> ScheduleDef {
        ScheduleDef {
            database_id: 0,
            tenant_id,
            name: "test_sched".into(),
            cron_expr: "* * * * *".into(),
            body_sql: body_sql.into(),
            scope: ScheduleScope::Normal,
            missed_policy: MissedPolicy::Skip,
            allow_overlap: true,
            enabled: true,
            target_collection: None,
            owner: owner.into(),
            created_at: 0,
        }
    }

    #[test]
    fn resolve_owner_identity_superuser_retains_superuser_authority() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        let uid = state
            .credentials
            .create_user("su", "pw", TenantId::new(0), vec![Role::Superuser])
            .unwrap();
        let sched = sample_schedule("su", 1, "BEGIN RETURN 1; END");

        let id = resolve_owner_identity(&state, &sched).expect("superuser owner resolves");
        assert_eq!(id.user_id, uid);
        assert_eq!(id.username, "su");
        assert_eq!(id.tenant_id, TenantId::new(1));
        assert!(id.is_superuser());
        assert!(!id.is_internal_service());
        assert_eq!(id.accessible_databases, DatabaseSet::All);
    }

    #[test]
    fn resolve_owner_identity_tenant_admin_is_not_superuser() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        let uid = state
            .credentials
            .create_user("tadm", "pw", TenantId::new(1), vec![Role::TenantAdmin])
            .unwrap();
        let sched = sample_schedule("tadm", 1, "BEGIN RETURN 1; END");

        let id = resolve_owner_identity(&state, &sched).expect("tenant_admin owner resolves");
        assert_eq!(id.user_id, uid);
        assert_eq!(id.username, "tadm");
        assert_eq!(id.tenant_id, TenantId::new(1));
        assert!(!id.is_superuser());
        assert!(!id.is_internal_service());
        assert!(id.has_role(&Role::TenantAdmin));
        assert!(id.can_access_database(DatabaseId::DEFAULT));
    }

    #[tokio::test]
    async fn resolve_owner_identity_refuses_demoted_readonly_owner() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        state
            .credentials
            .create_user("tadm", "pw", TenantId::new(1), vec![Role::TenantAdmin])
            .unwrap();
        state
            .credentials
            .update_roles("tadm", vec![Role::ReadOnly])
            .unwrap();
        let sched = sample_schedule("tadm", 1, "BEGIN RETURN 1; END");

        let err = resolve_owner_identity(&state, &sched).expect_err("demoted owner must fail");
        assert!(matches!(err, crate::Error::RejectedAuthz { .. }));

        let exec_err = execute_job(&state, &sched, 5)
            .await
            .expect_err("demoted owner schedule execution must fail");
        assert!(matches!(exec_err, crate::Error::RejectedAuthz { .. }));
    }

    #[test]
    fn resolve_owner_identity_refuses_a_tenant_admin_owner_during_a_lockdown() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        state
            .credentials
            .create_user("tadm", "pw", TenantId::new(1), vec![Role::TenantAdmin])
            .unwrap();
        state
            .credentials
            .create_user("su", "pw", TenantId::new(1), vec![Role::Superuser])
            .unwrap();
        let admin_job = sample_schedule("tadm", 1, "BEGIN RETURN 1; END");
        let super_job = sample_schedule("su", 1, "BEGIN RETURN 1; END");

        state.emergency.lockdown("drill");
        let err = resolve_owner_identity(&state, &admin_job)
            .expect_err("a lockdown refuses a tenant_admin owner's job");
        assert!(matches!(err, crate::Error::RejectedAuthz { .. }));
        resolve_owner_identity(&state, &super_job).expect("a superuser owner still runs");

        state.emergency.unlock();
        resolve_owner_identity(&state, &admin_job).expect("the job runs again after the unlock");
    }

    #[test]
    fn resolve_owner_identity_refuses_a_banned_owner() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        let uid = state
            .credentials
            .create_user("tadm", "pw", TenantId::new(1), vec![Role::TenantAdmin])
            .unwrap();
        let sched = sample_schedule("tadm", 1, "BEGIN RETURN 1; END");
        resolve_owner_identity(&state, &sched).expect("an unbanned owner resolves");

        state
            .blacklist
            .blacklist_user(&uid.to_string(), "drill", "test", 0)
            .unwrap();
        let err = resolve_owner_identity(&state, &sched).expect_err("a banned owner is refused");
        assert!(matches!(err, crate::Error::RejectedAuthz { .. }));
    }

    #[tokio::test]
    async fn resolve_owner_identity_refuses_missing_and_inactive_owner() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        let missing = sample_schedule("ghost", 1, "BEGIN RETURN 1; END");
        assert!(matches!(
            resolve_owner_identity(&state, &missing),
            Err(crate::Error::RejectedAuthz { .. })
        ));

        state
            .credentials
            .create_user("dormant", "pw", TenantId::new(1), vec![Role::TenantAdmin])
            .unwrap();
        let mut stored = state.credentials.stored_user("dormant").unwrap();
        stored.is_active = false;
        state.credentials.install_replicated_user(&stored, None);

        let inactive = sample_schedule("dormant", 1, "BEGIN RETURN 1; END");
        assert!(matches!(
            resolve_owner_identity(&state, &inactive),
            Err(crate::Error::RejectedAuthz { .. })
        ));
        assert!(matches!(
            execute_job(&state, &inactive, 5).await,
            Err(crate::Error::RejectedAuthz { .. })
        ));
    }

    #[test]
    fn resolve_owner_identity_refuses_cross_tenant_non_superuser() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        state
            .credentials
            .create_user("other_ta", "pw", TenantId::new(2), vec![Role::TenantAdmin])
            .unwrap();
        let sched = sample_schedule("other_ta", 1, "BEGIN RETURN 1; END");

        let err = resolve_owner_identity(&state, &sched)
            .expect_err("cross-tenant non-superuser owner must fail");
        assert!(matches!(err, crate::Error::RejectedAuthz { .. }));
    }

    #[tokio::test]
    async fn scheduled_job_refuses_disallowed_ddl() {
        let dir = tempfile::tempdir().unwrap();
        let (_, _, state, _, _) = crate::event::test_utils::event_test_deps(&dir);
        state
            .credentials
            .create_user("admin", "pw", TenantId::new(1), vec![Role::TenantAdmin])
            .unwrap();
        let sched = sample_schedule(
            "admin",
            1,
            "BEGIN CREATE COLLECTION rogue_from_schedule; END",
        );
        let err = execute_job(&state, &sched, 5)
            .await
            .expect_err("disallowed DDL in schedule body must fail");
        assert!(
            matches!(err, crate::Error::RejectedAuthz { .. }),
            "expected RejectedAuthz (42501), got {err:?}"
        );
    }
}
