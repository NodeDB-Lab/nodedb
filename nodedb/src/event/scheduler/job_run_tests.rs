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

/// A raised exception ends the job at its first attempt. A retry repeats the
/// raise and nothing else. A duplicate key keeps its one retry.
#[test]
fn a_raised_exception_is_not_retried() {
    use crate::control::server::shared::ddl::DdlError;
    use nodedb_types::error::sqlstate;

    let raised = crate::Error::from(DdlError::new(sqlstate::RAISE_EXCEPTION, "stop"));
    assert!(repeats_on_retry(&raised));
    let duplicate = crate::Error::from(DdlError::new(sqlstate::UNIQUE_VIOLATION, "dup"));
    assert!(!repeats_on_retry(&duplicate));
}
