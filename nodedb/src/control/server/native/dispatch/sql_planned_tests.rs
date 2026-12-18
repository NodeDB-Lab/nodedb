// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for native SQL planning under per-actor RLS isolation.

use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::PhysicalPlan;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::control::gateway::plan_cache::{can_reuse_plan_cache, hash_role_set};
use crate::control::planner::context::QueryContext;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::security::jwks::registry::VerifiedJwtClaims;
use crate::control::security::jwt::JwtClaims;
use crate::control::security::predicate_parser::{parse_predicate, validate_auth_refs};
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::security::rls::{PolicyType, RlsPolicy};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;
use nodedb_physical::physical_plan::{DocumentOp, QueryOp};

fn collect_scan_filters(plan: &PhysicalPlan, out: &mut Vec<ScanFilter>) {
    match plan {
        PhysicalPlan::Document(DocumentOp::Scan { rls_filters, .. }) => {
            if !rls_filters.is_empty() {
                let decoded: Vec<ScanFilter> =
                    zerompk::from_msgpack(rls_filters).expect("decode rls_filters");
                out.extend(decoded);
            }
        }
        PhysicalPlan::Query(QueryOp::Exchange(ex)) => {
            collect_scan_filters(&ex.child, out);
        }
        _ => {}
    }
}

fn filter_contains_string(filters: &[ScanFilter], target: &str) -> bool {
    filters.iter().any(|f| {
        matches!(&f.value, nodedb_types::Value::String(s) if s == target)
            || f.clauses
                .iter()
                .any(|group| filter_contains_string(group, target))
    })
}

fn filter_has_op(filters: &[ScanFilter], op: FilterOp) -> bool {
    filters
        .iter()
        .any(|f| f.op == op || f.clauses.iter().any(|group| filter_has_op(group, op)))
}

fn build_actor_scope<'a>(
    state: &'a Arc<SharedState>,
    identity: &'a AuthenticatedIdentity,
    claims: &'a VerifiedJwtClaims,
    session_id: &str,
) -> RequestAuthScope<'a> {
    RequestAuthScope::builder(identity, state.auth_stores())
        .with_session_database(Some(DatabaseId::DEFAULT))
        .with_session_id(session_id)
        .with_verified_jwt(claims)
        .build()
        .expect("build actor scope")
}

fn actor_claims(sub: &str, tenant_key: &str, roles: Vec<String>) -> VerifiedJwtClaims {
    let mut extra = std::collections::HashMap::new();
    extra.insert("tenant_key".into(), serde_json::json!(tenant_key));
    VerifiedJwtClaims::new_for_test(JwtClaims {
        sub: sub.into(),
        tenant_id: 1,
        roles,
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1_700_000_000,
        iss: "https://minter.my.emp.internal".into(),
        aud: vec!["nodedb".into()],
        user_id: 0,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra,
    })
}

#[tokio::test]
async fn two_actors_with_different_tenant_key_or_roles_never_share_polluted_plan() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("test.wal")).expect("wal"));
    let (dispatcher, _dp) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");

    let mut coll = StoredCollection::new(1, "emp_workers", "admin");
    coll.incarnation = nodedb_types::Hlc::new(1, 0);
    coll.fields = vec![
        ("id".into(), "text".into()),
        ("tenant_id".into(), "text".into()),
    ];
    state
        .credentials
        .catalog()
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("register collection");

    let pred = parse_predicate("($auth.roles CONTAINS 'admin') OR (tenant_id = $auth.tenant_key)")
        .expect("parse RLS policy");
    validate_auth_refs(&pred).expect("valid auth refs");
    let qualified = nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "emp_workers")
        .as_str()
        .to_owned();
    state
        .rls
        .create_policy(RlsPolicy {
            name: "emp_workers_tenant".into(),
            collection: qualified,
            display_collection: "emp_workers".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            compiled_predicate: Some(pred),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create RLS policy");

    let query_ctx = QueryContext::for_state_with_lease(&state);
    let sql = "SELECT id FROM emp_workers";

    let id_a = AuthenticatedIdentity::new_regular(
        10,
        "user_a",
        TenantId::new(1),
        AuthMethod::OidcBearer,
        vec![Role::ReadWrite],
        Some(DatabaseId::DEFAULT),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    let claims_a = actor_claims("user_a", "01JTENANT_ALPHA", vec!["readwrite".into()]);
    let scope_a = build_actor_scope(&state, &id_a, &claims_a, "s_a");

    let id_b = AuthenticatedIdentity::new_regular(
        11,
        "user_b",
        TenantId::new(1),
        AuthMethod::OidcBearer,
        vec![Role::ReadWrite],
        Some(DatabaseId::DEFAULT),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    let claims_b = actor_claims("user_b", "01JTENANT_BETA", vec!["readwrite".into()]);
    let scope_b = build_actor_scope(&state, &id_b, &claims_b, "s_b");

    let id_c = AuthenticatedIdentity::new_regular(
        12,
        "user_c",
        TenantId::new(1),
        AuthMethod::OidcBearer,
        vec![Role::Custom("admin".into())],
        Some(DatabaseId::DEFAULT),
        DatabaseSet::Some(smallvec::smallvec![DatabaseId::DEFAULT]),
    );
    let claims_c = actor_claims("user_c", "01JTENANT_ALPHA", vec!["admin".into()]);
    let scope_c = build_actor_scope(&state, &id_c, &claims_c, "s_c");

    // Active RLS disables cross-actor PlanCache reuse and role sets hash distinctly.
    let has_rls = !state
        .rls
        .all_policies_for_database(1, DatabaseId::DEFAULT)
        .is_empty();
    assert!(!can_reuse_plan_cache(has_rls));
    assert_ne!(hash_role_set(&["readwrite"]), hash_role_set(&["admin"]));

    async fn collect_filters_for(
        state: &SharedState,
        query_ctx: &QueryContext,
        scope: &RequestAuthScope<'_>,
        sql: &str,
    ) -> Vec<ScanFilter> {
        let sec = crate::control::planner::context::PlanSecurityContext {
            identity: scope.identity(),
            auth: scope.auth(),
            rls_store: &state.rls,
            redaction_store: &state.redaction,
            permissions: &state.permissions,
            roles: &state.roles,
            permission_tree: crate::control::planner::context::PermissionTreeSource::Live(
                &state.permission_cache,
            ),
        };
        let (tasks, _, _, _) = query_ctx
            .plan_sql_with_rls_and_versions(sql, scope.tenant_id(), scope.database_id(), &sec)
            .await
            .expect("plan SQL with RLS");
        let mut out = Vec::new();
        for task in &tasks {
            collect_scan_filters(&task.plan, &mut out);
        }
        out
    }

    let filters_a = collect_filters_for(&state, &query_ctx, &scope_a, sql).await;
    let filters_b = collect_filters_for(&state, &query_ctx, &scope_b, sql).await;
    let filters_c = collect_filters_for(&state, &query_ctx, &scope_c, sql).await;

    assert!(filter_contains_string(&filters_a, "01JTENANT_ALPHA"));
    assert!(!filter_contains_string(&filters_a, "01JTENANT_BETA"));

    assert!(filter_contains_string(&filters_b, "01JTENANT_BETA"));
    assert!(!filter_contains_string(&filters_b, "01JTENANT_ALPHA"));

    assert!(filter_has_op(&filters_c, FilterOp::MatchAll));
    assert!(!filter_contains_string(&filters_c, "01JTENANT_ALPHA"));
}
