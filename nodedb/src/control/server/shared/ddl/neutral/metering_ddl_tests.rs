// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
use crate::control::security::jit::auth_user::AuthUserRecord;
use crate::control::security::metering::access::UsageAccess;
use crate::control::security::metering::counter::UsageEvent;
use crate::control::security::metering::quota::{QuotaDefinition, QuotaEnforcement};
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn regular(
    user_id: u64,
    username: &str,
    tenant_id: u64,
    roles: Vec<Role>,
) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        username,
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        roles,
        None,
        DatabaseSet::All,
    )
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn register_auth_user(state: &SharedState, id: &str, tenant_id: u64) {
    state
        .auth_users
        .upsert(AuthUserRecord {
            id: id.to_string(),
            username: id.to_string(),
            email: String::new(),
            tenant_id,
            provider: "test".into(),
            first_seen: 0,
            last_seen: 0,
            is_active: true,
            status: crate::control::security::auth_context::AuthStatus::Active,
            is_external: true,
            synced_claims: Default::default(),
            escalation_suspensions: 0,
        })
        .expect("register auth user");
}

fn seed_metering(state: &SharedState) {
    register_auth_user(state, "101", 1);
    register_auth_user(state, "102", 1);
    register_auth_user(state, "201", 2);

    state
        .orgs
        .create_org("org_t1", "Org T1", 1)
        .expect("org_t1");
    state
        .orgs
        .create_org("org_t2", "Org T2", 2)
        .expect("org_t2");
    state
        .orgs
        .add_member("org_t1", "101", "member")
        .expect("member");

    let now = crate::control::security::time::now_secs();
    state
        .quota_manager
        .define_quota(QuotaDefinition {
            scope_name: "pro:all".into(),
            max_tokens: 1000,
            period_secs: 3600,
            enforcement: QuotaEnforcement::Hard,
            warning_threshold: 0.8,
        })
        .expect("define quota");
    state.quota_manager.record_usage("pro:all", "101", 111, now);
    state.quota_manager.record_usage("pro:all", "102", 222, now);
    state.quota_manager.record_usage("pro:all", "201", 333, now);
    state
        .quota_manager
        .record_usage("pro:all", "org_t1", 444, now);
    state
        .quota_manager
        .record_usage("pro:all", "org_t2", 555, now);

    state.usage_store.ingest(vec![
        UsageEvent {
            auth_user_id: "101".into(),
            org_id: "org_t1".into(),
            tenant_id: 1,
            collection: "c1".into(),
            engine: "kv".into(),
            operation: "get".into(),
            access: UsageAccess::Read,
            tokens: 10,
            timestamp_secs: now,
        },
        UsageEvent {
            auth_user_id: "102".into(),
            org_id: "".into(),
            tenant_id: 1,
            collection: "c2".into(),
            engine: "kv".into(),
            operation: "put".into(),
            access: UsageAccess::Write,
            tokens: 20,
            timestamp_secs: now,
        },
        UsageEvent {
            auth_user_id: "201".into(),
            org_id: "org_t2".into(),
            tenant_id: 2,
            collection: "c3".into(),
            engine: "kv".into(),
            operation: "get".into(),
            access: UsageAccess::Read,
            tokens: 30,
            timestamp_secs: now,
        },
    ]);
}

fn row_field(res: Vec<DdlResult>, row_idx: usize, col: &str) -> String {
    match &res[0] {
        DdlResult::Rows(rows) => rows.rows[row_idx][col]
            .as_str()
            .expect("string col")
            .to_string(),
        other => panic!("expected rows, got {other:?}"),
    }
}

fn row_count(res: Vec<DdlResult>) -> usize {
    match &res[0] {
        DdlResult::Rows(rows) => rows.rows.len(),
        other => panic!("expected rows, got {other:?}"),
    }
}

#[test]
fn show_quota_honors_org_filter_and_enforces_boundaries() {
    let (state, _dir) = test_state();
    seed_metering(&state);

    let u101 = regular(101, "u101", 1, vec![Role::ReadWrite]);
    let u102 = regular(102, "u102", 1, vec![Role::ReadWrite]);
    let admin1 = regular(100, "admin1", 1, vec![Role::TenantAdmin]);
    let su = superuser();

    // Org filter must resolve org usage rather than ignoring `_org_filter`.
    let res = show_quota(&state, &u101, &["SHOW", "QUOTA", "FOR", "ORG", "'org_t1'"])
        .expect("org member can inspect org quota");
    assert_eq!(row_field(res, 0, "used_tokens"), "444");

    // Same-tenant non-member regular user cannot view org_t1 quota (42501).
    let err = show_quota(&state, &u102, &["SHOW", "QUOTA", "FOR", "ORG", "'org_t1'"])
        .expect_err("non-member refused");
    assert_eq!(err.sqlstate, "42501");

    // Same-tenant admin can view org_t1 quota and any tenant 1 user quota.
    let res = show_quota(
        &state,
        &admin1,
        &["SHOW", "QUOTA", "FOR", "ORG", "'org_t1'"],
    )
    .expect("tenant_admin can inspect own-tenant org");
    assert_eq!(row_field(res, 0, "used_tokens"), "444");
    let res = show_quota(
        &state,
        &admin1,
        &["SHOW", "QUOTA", "FOR", "AUTH", "USER", "'102'"],
    )
    .expect("tenant_admin can inspect own-tenant user");
    assert_eq!(row_field(res, 0, "used_tokens"), "222");

    // Regular user can view own quota, but gets 42501 for another user in same tenant.
    let res = show_quota(
        &state,
        &u101,
        &["SHOW", "QUOTA", "FOR", "AUTH", "USER", "'101'"],
    )
    .expect("self quota");
    assert_eq!(row_field(res, 0, "used_tokens"), "111");
    let err = show_quota(
        &state,
        &u101,
        &["SHOW", "QUOTA", "FOR", "AUTH", "USER", "'102'"],
    )
    .expect_err("other user same tenant refused");
    assert_eq!(err.sqlstate, "42501");

    // Cross-tenant targets return 42704 even for tenant_admin.
    let err = show_quota(
        &state,
        &admin1,
        &["SHOW", "QUOTA", "FOR", "AUTH", "USER", "'201'"],
    )
    .expect_err("cross-tenant user hidden");
    assert_eq!(err.sqlstate, "42704");
    let err = show_quota(
        &state,
        &admin1,
        &["SHOW", "QUOTA", "FOR", "ORG", "'org_t2'"],
    )
    .expect_err("cross-tenant org hidden");
    assert_eq!(err.sqlstate, "42704");

    // Superuser sees tenant 2 org and user quotas.
    let res = show_quota(&state, &su, &["SHOW", "QUOTA", "FOR", "ORG", "'org_t2'"])
        .expect("superuser org_t2");
    assert_eq!(row_field(res, 0, "used_tokens"), "555");

    // Missing or malformed FOR target is rejected with 42601.
    let err = show_quota(&state, &su, &["SHOW", "QUOTA"]).expect_err("missing FOR");
    assert_eq!(err.sqlstate, "42601");
    let err = show_quota(&state, &su, &["SHOW", "QUOTA", "FOR", "BOGUS", "'x'"])
        .expect_err("malformed FOR");
    assert_eq!(err.sqlstate, "42601");
}

#[test]
fn show_usage_enforces_tenant_user_and_org_boundaries() {
    let (state, _dir) = test_state();
    seed_metering(&state);

    let u101 = regular(101, "u101", 1, vec![Role::ReadWrite]);
    let u102 = regular(102, "u102", 1, vec![Role::ReadWrite]);
    let admin1 = regular(100, "admin1", 1, vec![Role::TenantAdmin]);
    let su = superuser();

    // Unfiltered SHOW USAGE: superuser sees all 3; tenant_admin sees tenant 1's 2;
    // regular user sees only own event.
    assert_eq!(
        row_count(show_usage(&state, &su, &["SHOW", "USAGE"]).expect("su")),
        3
    );
    assert_eq!(
        row_count(show_usage(&state, &admin1, &["SHOW", "USAGE"]).expect("admin1")),
        2
    );
    let u101_unfiltered = show_usage(&state, &u101, &["SHOW", "USAGE"]).expect("u101");
    assert_eq!(row_count(u101_unfiltered), 1);

    // Filtered SHOW USAGE FOR AUTH USER: self ok, same-tenant other 42501, cross-tenant 42704.
    let own = show_usage(
        &state,
        &u101,
        &["SHOW", "USAGE", "FOR", "AUTH", "USER", "'101'"],
    )
    .expect("own usage");
    assert_eq!(row_field(own, 0, "tokens"), "10");

    let err = show_usage(
        &state,
        &u101,
        &["SHOW", "USAGE", "FOR", "AUTH", "USER", "'102'"],
    )
    .expect_err("other user same tenant refused");
    assert_eq!(err.sqlstate, "42501");

    let err = show_usage(
        &state,
        &admin1,
        &["SHOW", "USAGE", "FOR", "AUTH", "USER", "'201'"],
    )
    .expect_err("cross-tenant user hidden");
    assert_eq!(err.sqlstate, "42704");

    // Filtered SHOW USAGE FOR ORG: member/admin ok, non-member 42501, cross-tenant org 42704.
    let org_u = show_usage(&state, &u101, &["SHOW", "USAGE", "FOR", "ORG", "'org_t1'"])
        .expect("org member usage");
    assert_eq!(row_field(org_u, 0, "tokens"), "10");

    let err = show_usage(&state, &u102, &["SHOW", "USAGE", "FOR", "ORG", "'org_t1'"])
        .expect_err("non-member org refused");
    assert_eq!(err.sqlstate, "42501");

    let err = show_usage(
        &state,
        &admin1,
        &["SHOW", "USAGE", "FOR", "ORG", "'org_t2'"],
    )
    .expect_err("cross-tenant org hidden");
    assert_eq!(err.sqlstate, "42704");
}
