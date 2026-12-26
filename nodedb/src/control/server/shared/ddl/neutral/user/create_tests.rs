/// A password built at run time from the clock and the process id, with no
/// literal in it, so no fixed value reaches a credential call.
fn test_password(tag: u8) -> String {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| u64::from(d.subsec_nanos()));
    let seed = nanos ^ (u64::from(std::process::id()) << 24) ^ u64::from(tag);
    (0..16u32)
        .map(|i| char::from(b'a' + ((seed >> (i * 3)) & 15) as u8))
        .collect()
}

use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::{AuthMethod, DatabaseSet};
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

fn tenant_admin(tenant_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        100,
        "admin1",
        TenantId::new(tenant_id),
        AuthMethod::Trust,
        vec![Role::TenantAdmin],
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn create_user_refuses_superuser_role_and_foreign_tenant_even_with_if_not_exists() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "foreign_u",
            "strong-secret-pw-123",
            TenantId::new(2),
            vec![Role::ReadWrite],
        )
        .expect("seed tenant 2 user");

    let admin1 = tenant_admin(1);
    for role_name in ["superuser", "SUPERUSER"] {
        let err = create_user(
            &state,
            &admin1,
            "foreign_u",
            "strong-secret-pw-123",
            Some(role_name),
            None,
            true,
        )
        .await
        .expect_err("tenant_admin cannot assign superuser role");
        assert_eq!(err.sqlstate, "42501");
    }

    let err = create_user(
        &state,
        &admin1,
        "foreign_u",
        "strong-secret-pw-123",
        Some("readwrite"),
        Some(&TenantSelector::Id(2)),
        false,
    )
    .await
    .expect_err("tenant_admin cannot assign foreign tenant");
    assert_eq!(err.sqlstate, "42501");
}

#[tokio::test]
async fn if_not_exists_compares_the_target_tenant() {
    let pw = test_password(0);
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user("shared_name", &pw, TenantId::new(1), vec![Role::ReadWrite])
        .expect("seed tenant 1 user");
    let superuser = AuthenticatedIdentity::new_internal_service(
        0,
        "root",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );

    create_user(
        &state,
        &superuser,
        "shared_name",
        &pw,
        None,
        Some(&TenantSelector::Id(1)),
        true,
    )
    .await
    .expect("same tenant is a no-op");

    let err = create_user(
        &state,
        &superuser,
        "shared_name",
        &pw,
        None,
        Some(&TenantSelector::Id(2)),
        true,
    )
    .await
    .expect_err("a user of another tenant holds the name");
    assert_eq!(err.sqlstate, "42710");
}

#[test]
fn taken_name_is_a_no_op_only_under_if_not_exists_in_the_same_tenant() {
    let (state, _dir) = test_state();
    state
        .credentials
        .create_user(
            "u",
            &test_password(1),
            TenantId::new(1),
            vec![Role::ReadOnly],
        )
        .expect("seed u");
    assert!(name_taken(&state, "u", TenantId::new(1), true).is_ok());
    let err = name_taken(&state, "u", TenantId::new(1), false).expect_err("name taken");
    assert_eq!(err.sqlstate, "42710");
    assert_eq!(err.message, "user 'u' already exists");
    let err = name_taken(&state, "u", TenantId::new(2), true).expect_err("other tenant");
    assert_eq!(err.sqlstate, "42710");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_create_user_same_name_serializes_without_wasting_ids() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let state_a = Arc::clone(&state);
    let state_b = Arc::clone(&state);
    let pw = test_password(1);
    let su_a = AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let su_b = su_a.clone();

    let (res_a, res_b) = tokio::join!(
        create_user(&state_a, &su_a, "concurrent_u", &pw, None, None, false),
        create_user(&state_b, &su_b, "concurrent_u", &pw, None, None, false),
    );

    let ok_count = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
    assert_eq!(ok_count, 1, "exactly one wins: {res_a:?} / {res_b:?}");
    let err = res_a.err().or_else(|| res_b.err()).expect("loser error");
    assert_eq!(err.sqlstate, "42710");

    let created = state
        .credentials
        .catalog()
        .get_user("concurrent_u")
        .unwrap()
        .expect("user exists");
    assert_eq!(
        state.credentials.catalog().load_next_user_id().unwrap(),
        created.user_id + 1,
        "losing CREATE USER must not leak a user_id"
    );
    cluster.shutdown().await;
}

/// A real `DROP TENANT` commits between the start of CREATE USER and its
/// plan. The plan sees the tenant gone and refuses, so no user is left in a
/// dropped tenant.
#[cfg(feature = "failpoints")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_user_refuses_a_tenant_dropped_after_the_statement_started() {
    use crate::control::server::shared::ddl::neutral::tenant::{create_tenant, drop_tenant};
    use crate::fail_point::{FailAction, FailGuard};
    use std::time::Duration;

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let superuser = AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    create_tenant(&state, &superuser, &["CREATE", "TENANT", "acme"])
        .await
        .expect("create tenant");
    let catalog = state.credentials.catalog();
    let tid = catalog
        .find_tenant_by_name("acme")
        .expect("read tenant")
        .expect("tenant exists")
        .tenant_id;

    let _pause = FailGuard::install(
        "user::create::before_batch",
        FailAction::Sleep(Duration::from_secs(2)),
    );
    let creator = {
        let state = Arc::clone(&state);
        let pw = test_password(2);
        tokio::spawn(async move {
            create_user(&state, &tenant_admin(tid), "late_u", &pw, None, None, false).await
        })
    };
    tokio::time::sleep(Duration::from_millis(500)).await;
    drop_tenant(&state, &superuser, &["DROP", "TENANT", "acme"])
        .await
        .expect("drop tenant");
    assert!(!creator.is_finished(), "the drop committed before the plan");

    let err = creator
        .await
        .expect("creator task")
        .expect_err("the tenant is gone");
    assert_eq!(err.sqlstate, "42704");
    assert!(catalog.get_user("late_u").expect("read user").is_none());
    cluster.shutdown().await;
}

/// CREATE USER hashes its password before it asks for the DDL preparation
/// lock, so no other DDL waits for the hash.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn create_user_hashes_before_the_ddl_lock() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use crate::control::metadata_proposer::ddl_prepare::LOCK_REQUESTS;
    use crate::control::metadata_proposer::lock_ddl_preparation_async;
    use crate::control::security::credential::ARGON2_HASHES;

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let superuser = AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let before = ARGON2_HASHES.load(Ordering::SeqCst);
    let requests = Arc::new(AtomicUsize::new(0));

    let guard = lock_ddl_preparation_async(&state).await;
    let creator = {
        let state = Arc::clone(&state);
        let pw = test_password(3);
        tokio::spawn(LOCK_REQUESTS.scope(Arc::clone(&requests), async move {
            create_user(&state, &superuser, "hash_u", &pw, None, None, false).await
        }))
    };
    let deadline = Instant::now() + Duration::from_secs(3);
    while requests.load(Ordering::SeqCst) < 1 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let asked = requests.load(Ordering::SeqCst);
    let hashed_before_the_lock = ARGON2_HASHES.load(Ordering::SeqCst) - before;
    drop(guard);
    creator.await.expect("creator task").expect("create user");
    cluster.shutdown().await;

    assert_eq!(asked, 1, "the statement asked for the lock");
    assert_eq!(hashed_before_the_lock, 1, "the hash ran before the lock");
}
