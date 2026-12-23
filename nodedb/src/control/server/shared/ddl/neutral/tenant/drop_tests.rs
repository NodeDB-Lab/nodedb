// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_sql::ddl_ast::TenantSelector;

use super::*;
use crate::control::cluster::test_one_node::boot;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::ddl::neutral::tenant::create_tenant;
use crate::control::server::shared::ddl::neutral::user::create_user;

static TEST_PASSWORD: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| "p".repeat(20));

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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn drop_tenant_atomic_batch_plans_admin_drop_before_tenant_delete() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let su = superuser();
    create_tenant(&state, &su, &["CREATE", "TENANT", "acme"])
        .await
        .expect("create tenant");
    let catalog = state.credentials.catalog();
    let tenant = catalog
        .find_tenant_by_name("acme")
        .unwrap()
        .expect("tenant exists");

    let plan = plan_tenant_drop(&state, catalog, &su, "acme", false).expect("plan");
    match plan {
        TenantDropPlan::Commit { entries, audit } => {
            assert_eq!(audit.tenant_id, TenantId::new(tenant.tenant_id));
            assert_eq!(audit.dropped_admin, Some(("acme_admin".to_string(), 0)));
            assert!(matches!(
                entries.as_slice(),
                [
                    CatalogEntry::DropUser { username },
                    CatalogEntry::DeleteTenant { tenant_id },
                ] if username == "acme_admin" && *tenant_id == tenant.tenant_id
            ));
        }
        _ => panic!("expected Commit plan"),
    }

    // Adding a non-admin user blocks the drop inside the planner.
    create_user(
        &state,
        &su,
        "acme_member",
        &TEST_PASSWORD,
        None,
        Some(&TenantSelector::Name("acme".into())),
        false,
    )
    .await
    .expect("create member");
    let err = drop_tenant(&state, &su, &["DROP", "TENANT", "acme"])
        .await
        .expect_err("non-admin user must block DROP TENANT");
    assert_eq!(err.sqlstate, "42501");
    assert!(catalog.find_tenant_by_name("acme").unwrap().is_some());
    assert!(catalog.get_user("acme_admin").unwrap().is_some());

    cluster.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_drop_tenant_and_create_user_never_leaves_ghost_tenant() {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let su = superuser();
    create_tenant(&state, &su, &["CREATE", "TENANT", "race_t"])
        .await
        .expect("create tenant");
    let tid = state
        .credentials
        .catalog()
        .find_tenant_by_name("race_t")
        .unwrap()
        .unwrap()
        .tenant_id;

    let s_drop = Arc::clone(&state);
    let s_user = Arc::clone(&state);
    let id_drop = superuser();
    let id_user = superuser();
    let selector = TenantSelector::Name("race_t".into());

    let (drop_res, user_res) = tokio::join!(
        drop_tenant(&s_drop, &id_drop, &["DROP", "TENANT", "race_t"]),
        create_user(
            &s_user,
            &id_user,
            "race_member",
            &TEST_PASSWORD,
            None,
            Some(&selector),
            false,
        ),
    );

    let catalog = state.credentials.catalog();
    let tenant_present = catalog
        .load_all_tenants()
        .unwrap()
        .iter()
        .any(|t| t.tenant_id == tid);
    let member_present = catalog.get_user("race_member").unwrap().is_some();
    let admin_present = catalog.get_user("race_t_admin").unwrap().is_some();

    // Exactly one of the two orders must hold:
    // 1. DROP won: tenant, admin, and member are all absent; CREATE USER failed 42704.
    // 2. CREATE USER won: tenant, admin, and member all exist; DROP TENANT failed 42501.
    if drop_res.is_ok() {
        let err = user_res.expect_err("CREATE USER must fail after DROP TENANT");
        assert_eq!(err.sqlstate, "42704");
        assert!(!tenant_present && !admin_present && !member_present);
    } else {
        let err = drop_res.expect_err("DROP TENANT must fail after CREATE USER");
        assert_eq!(err.sqlstate, "42501");
        user_res.expect("CREATE USER won");
        assert!(tenant_present && admin_present && member_present);
    }

    cluster.shutdown().await;
}

fn approver(user_id: u64, username: &str) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        user_id,
        username,
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

/// The second approver's drop passes the two-party check in its plan, then
/// the full audit buffer refuses its DDL intent before the propose. The
/// approval survives the refusal, so the same approver retries and the drop
/// commits. The commit spends the approval.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_drop_refused_after_its_plan_keeps_the_two_party_approval() {
    use std::time::Duration;

    use crate::control::security::audit::{
        DEFAULT_FLUSH_BOUND, HARD_BOUND_MULTIPLE, lock_audit_log,
    };
    use crate::control::server::shared::session::audit_context::AuditScope;
    use crate::control::server::shared::session::conn_scope;

    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    let su = superuser();
    for name in ["approver_a", "approver_b"] {
        create_user(
            &state,
            &su,
            name,
            &TEST_PASSWORD,
            Some("superuser"),
            None,
            false,
        )
        .await
        .expect("create approver");
    }
    create_tenant(&state, &su, &["CREATE", "TENANT", "acme"])
        .await
        .expect("create tenant");
    let catalog = state.credentials.catalog();
    let tid = catalog
        .find_tenant_by_name("acme")
        .unwrap()
        .expect("tenant exists")
        .tenant_id;
    let (first, second) = (approver(901, "approver_a"), approver(902, "approver_b"));
    let statement = ["DROP", "TENANT", "acme"];

    let waiting = drop_tenant(&state, &first, &statement)
        .await
        .expect_err("the first approval waits");
    assert_eq!(waiting.sqlstate, "42000");

    let control = lock_audit_log(&state.audit).flush_control();
    control.inject_catalog_fault(true);
    {
        let mut log = lock_audit_log(&state.audit);
        log.set_flush_bound(1);
        for i in 0..HARD_BOUND_MULTIPLE {
            log.record(AuditEvent::AdminAction, None, "filler", &format!("{i}"));
        }
        assert!(log.is_full());
    }
    let refused = tokio::time::timeout(
        Duration::from_secs(30),
        conn_scope::scoped(async {
            let _audit = AuditScope::statement(&second, "DROP TENANT acme");
            drop_tenant(&state, &second, &statement).await
        }),
    )
    .await
    .expect("the refused drop returns")
    .expect_err("a full audit buffer refuses the drop");
    assert!(
        refused.message.contains("audit buffer is full"),
        "the intent record refused the drop after its plan: {refused:?}"
    );
    assert!(catalog.find_tenant_by_name("acme").unwrap().is_some());

    control.inject_catalog_fault(false);
    assert!(state.flush_audit_log(), "the catalog is back");
    lock_audit_log(&state.audit).set_flush_bound(DEFAULT_FLUSH_BOUND);

    drop_tenant(&state, &second, &statement)
        .await
        .expect("the second approver retries with the kept approval");
    assert!(catalog.find_tenant_by_name("acme").unwrap().is_none());
    assert!(
        state
            .emergency
            .check_two_party_approval(&format!("DROP TENANT {tid}"), "approver_b")
            .is_pending(),
        "the commit spent the approval"
    );

    cluster.shutdown().await;
}
