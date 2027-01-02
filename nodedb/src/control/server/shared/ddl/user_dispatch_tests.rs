// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::bridge::dispatch::{BridgeResponse, CoreChannelDataSide, Dispatcher};
use crate::bridge::envelope::{Payload, PhysicalPlan, Response, Status};
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::state::SharedState;
use crate::types::{Lsn, TenantId};
use crate::wal::WalManager;
use nodedb_physical::physical_plan::KvOp;

use super::*;

fn trivial_kv_get_plan() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Get {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "widgets"),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn bare_state(wal_name: &str) -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join(wal_name)).expect("open test WAL"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

/// An identity whose session default database differs from the database
/// the caller passed in for this dispatch. An RLS policy comparing
/// `database_id = $auth.database_id` must see the passed-in database.
/// This test fails if `resolve_dispatch_scope` resolves `$auth.database_id`
/// from `identity.default_database` instead of the passed-in
/// `database_id`. It asserts both
/// `scope.database_id()` (what lands on the task) and
/// `scope.auth().database_id` (what RLS substitutes for `$auth.*`)
/// equal the passed-in database, not the identity's default.
#[test]
fn scope_database_and_auth_database_track_passed_in_database_not_identity_default() {
    let (state, _dir) = bare_state("test.wal");

    let identity_default = DatabaseId::new(7);
    let dispatch_target = DatabaseId::new(99);
    assert_ne!(identity_default, dispatch_target);

    let mut identity = AuthenticatedIdentity::new_regular(
        1,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    identity.default_database = Some(identity_default);

    let scope = resolve_dispatch_scope(
        &state,
        &identity,
        dispatch_target,
        RequestAdmission::NotYetAdmitted {
            peer_addr: "127.0.0.1:5432",
        },
        None,
        None,
    )
    .expect("resolve dispatch scope");

    assert_eq!(scope.database_id(), dispatch_target);
    assert_eq!(scope.auth().database_id, Some(dispatch_target));
}

/// End-to-end sanity check that the resolved scope's database is what
/// actually lands on the authorized `PhysicalTask`, using the same
/// mismatched-identity setup as the test above.
///
/// Neither database here names a clone, so the gate must hand back the
/// capability rather than serving the request itself — asserted, because a
/// `Handled` outcome will carry no task for the database claim to be made
/// about at all.
#[tokio::test]
async fn authorized_task_database_matches_passed_in_database_not_identity_default() {
    let (state, _dir) = bare_state("test.wal");

    let identity_default = DatabaseId::new(7);
    let dispatch_target = DatabaseId::new(99);

    let mut identity = AuthenticatedIdentity::new_regular(
        1,
        "alice",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    identity.default_database = Some(identity_default);

    let plan = trivial_kv_get_plan();

    let outcome = authorize_for_identity(AuthorizeIdentityRequest {
        state: &state,
        identity: &identity,
        database_id: dispatch_target,
        collection: "widgets",
        plan,
        admission: RequestAdmission::NotYetAdmitted {
            peer_addr: "127.0.0.1:9",
        },
        txn_id: None,
        verified_jwt: None,
        session_id: None,
    })
    .await
    .expect("authorize task for identity");

    let CloneCheckedOutcome::Proceed(checked) = outcome else {
        panic!("a non-clone collection must not be served by a clone hook");
    };
    assert_eq!(checked.database_id(), dispatch_target);
}

/// A caller that already ran the transport's own admission gate is not
/// charged against the rate-limit budget a second time here.
/// `check_request_admission` has no test-visible counter, so this test
/// pins the observable contract: `AlreadyAdmitted` runs no blacklist
/// check, so a blacklisted identity stays authorized when the caller
/// asserts it already admitted the request.
#[tokio::test]
async fn already_admitted_skips_the_gate_even_for_a_blacklisted_identity() {
    let (state, _dir) = bare_state("test.wal");

    let identity = AuthenticatedIdentity::new_regular(
        2,
        "blocked-user",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    );
    state
        .blacklist
        .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
        .expect("blacklist user");

    // `NotYetAdmitted` still enforces the gate: the blacklist rejects it.
    let denied = authorize_for_identity(AuthorizeIdentityRequest {
        state: &state,
        identity: &identity,
        database_id: DatabaseId::DEFAULT,
        collection: "widgets",
        plan: trivial_kv_get_plan(),
        admission: RequestAdmission::NotYetAdmitted {
            peer_addr: "127.0.0.1:9",
        },
        txn_id: None,
        verified_jwt: None,
        session_id: None,
    })
    .await;
    assert!(
        denied.is_err(),
        "NotYetAdmitted must still run the full gate and reject a blacklisted identity"
    );

    // `AlreadyAdmitted` skips it: the same blacklisted identity is
    // authorized, because the caller's own transport entry already
    // admitted (or rejected) this request.
    let allowed = authorize_for_identity(AuthorizeIdentityRequest {
        state: &state,
        identity: &identity,
        database_id: DatabaseId::DEFAULT,
        collection: "widgets",
        plan: trivial_kv_get_plan(),
        admission: RequestAdmission::AlreadyAdmitted,
        txn_id: None,
        verified_jwt: None,
        session_id: None,
    })
    .await;
    assert!(
        allowed.is_ok(),
        "AlreadyAdmitted must skip the gate so an already-admitted request is not \
         double-charged or re-evaluated"
    );
}

/// Returns state plus the fake Data-Plane data-side and the backing
/// `TempDir` guard — the caller must keep the guard alive for as long as
/// `state` is in use.
fn metering_fixture() -> (Arc<SharedState>, CoreChannelDataSide, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, mut sides) = Dispatcher::new(1, 64);
    let side = sides.pop().expect("one data side");
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, side, dir)
}

/// `metering_config` has no live-mutation path by design — reach in via
/// `Arc::get_mut` while the test is still the sole owner of the freshly
/// constructed state, before any clone escapes (e.g. into a spawned
/// responder task). Same pattern as `metering::tests::enable_metering`.
fn enable_metering(state: &mut Arc<SharedState>) {
    Arc::get_mut(state)
        .expect("sole owner in test")
        .metering_config
        .enabled = true;
}

/// Fake Data-Plane responder: pops the one dispatched request off `side`
/// and answers it `Ok` with an empty payload, so `dispatch_for_identity`
/// completes its round trip without a real Data-Plane core.
async fn respond_ok_once(mut side: CoreChannelDataSide, state: Arc<SharedState>) {
    let deadline = Instant::now() + std::time::Duration::from_secs(5);
    let mut handled = false;
    while !handled && Instant::now() < deadline {
        if let Ok(request) = side.request_rx.try_pop() {
            side.response_tx
                .try_push(BridgeResponse {
                    inner: Response {
                        request_id: request.inner.request_id,
                        status: Status::Ok,
                        attempt: 1,
                        partial: false,
                        payload: Payload::empty(),
                        watermark_lsn: Lsn::ZERO,
                        error_code: None,
                        stage_vote: None,
                        read_vshards: crate::types::ReadShards::new(),
                        write_set: Vec::new(),
                        read_surrogates: None,
                    },
                })
                .expect("fake data-plane response queue has capacity");
            handled = true;
        }
        state.poll_and_route_responses();
        tokio::task::yield_now().await;
    }
    assert!(handled, "fake data plane received the dispatched request");
    state.poll_and_route_responses();
}

fn regular_identity(user_id: u64) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        user_id,
        "regular-user",
        TenantId::new(1),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::All,
    )
}

fn dispatch_req<'a>(
    state: &'a SharedState,
    identity: &'a AuthenticatedIdentity,
    admission: RequestAdmission<'a>,
) -> DispatchRequest<'a> {
    DispatchRequest {
        state,
        identity,
        database_id: DatabaseId::DEFAULT,
        collection: "widgets",
        plan: trivial_kv_get_plan(),
        deadline: StatementDeadline::after(Duration::from_secs(5)),
        admission,
        linearizable: false,
        txn_id: None,
        verified_jwt: None,
        session_id: None,
    }
}

/// A successful dispatch through this door records exactly one usage
/// event, attributed to the dispatched plan's collection and engine.
#[tokio::test]
async fn successful_dispatch_records_one_event_with_collection_and_engine() {
    let (mut state, side, _dir) = metering_fixture();
    enable_metering(&mut state);
    let identity = regular_identity(1);

    let responder = tokio::spawn(respond_ok_once(side, Arc::clone(&state)));
    let result = dispatch_for_identity(dispatch_req(
        &state,
        &identity,
        RequestAdmission::AlreadyAdmitted,
    ))
    .await;
    responder.await.expect("responder completes");

    assert!(result.is_ok(), "dispatch through the door must succeed");
    let events = state.usage_counter.drain();
    assert_eq!(
        events.len(),
        1,
        "exactly one usage event per dispatched task"
    );
    assert_eq!(events[0].collection, "widgets");
    assert_eq!(events[0].engine, "kv");
}

/// A denied dispatch — rejected before it ever reaches the Data Plane —
/// performed no billable work and must record nothing.
#[tokio::test]
async fn denied_dispatch_records_nothing() {
    let (mut state, _side, _dir) = metering_fixture();
    enable_metering(&mut state);
    let identity = regular_identity(2);
    state
        .blacklist
        .blacklist_user(&identity.user_id.to_string(), "test ban", "admin", 0)
        .expect("blacklist user");

    let result = dispatch_for_identity(dispatch_req(
        &state,
        &identity,
        RequestAdmission::NotYetAdmitted {
            peer_addr: "127.0.0.1:9",
        },
    ))
    .await;

    assert!(result.is_err(), "a blacklisted identity must be denied");
    assert_eq!(state.usage_counter.total_tokens(), 0);
}

/// An internal-service identity's dispatch succeeds but is never metered
/// — billing a tenant for server-owned work will be wrong.
#[tokio::test]
async fn internal_service_identity_records_nothing_on_success() {
    let (mut state, side, _dir) = metering_fixture();
    enable_metering(&mut state);
    let identity = AuthenticatedIdentity::new_internal_service(
        3,
        "internal-service",
        TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    );

    let responder = tokio::spawn(respond_ok_once(side, Arc::clone(&state)));
    let result = dispatch_for_identity(dispatch_req(
        &state,
        &identity,
        RequestAdmission::AlreadyAdmitted,
    ))
    .await;
    responder.await.expect("responder completes");

    assert!(
        result.is_ok(),
        "internal-service dispatch must still succeed"
    );
    assert_eq!(state.usage_counter.total_tokens(), 0);
}

/// Metering disabled (the default) records nothing on a successful
/// dispatch — proves this change is inert for every existing caller that
/// never enables `metering_config`.
#[tokio::test]
async fn metering_disabled_by_default_records_nothing_on_success() {
    let (state, side, _dir) = metering_fixture();
    assert!(!state.metering_config.enabled, "default config is disabled");
    let identity = regular_identity(4);

    let responder = tokio::spawn(respond_ok_once(side, Arc::clone(&state)));
    let result = dispatch_for_identity(dispatch_req(
        &state,
        &identity,
        RequestAdmission::AlreadyAdmitted,
    ))
    .await;
    responder.await.expect("responder completes");

    assert!(
        result.is_ok(),
        "dispatch must still succeed with metering disabled"
    );
    assert_eq!(state.usage_counter.total_tokens(), 0);
}

/// Permission-tree filtering runs inside `authorize_for_identity` once and
/// injects the accessible-subtree predicate into the dispatched plan.
#[tokio::test]
async fn authorize_for_identity_injects_permission_tree_filter() {
    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_types::CollectionType;

    use crate::control::security::catalog::StoredCollection;
    use crate::control::security::permission_tree::TreeKey;
    use crate::control::security::permission_tree::scope::TreeScope;
    use crate::control::security::permission_tree::types::{
        DEFAULT_DELETE_LEVEL, DEFAULT_LEVELS, DEFAULT_READ_LEVEL, DEFAULT_WRITE_LEVEL,
        PermissionGrant, PermissionTreeDef,
    };

    let (state, _dir) = bare_state("pt-dispatch.wal");

    let db = DatabaseId::DEFAULT;
    let tenant = TenantId::new(1);
    for name in ["docs", "grants"] {
        let mut coll = StoredCollection::stamped_for_test(tenant.as_u64(), name, "admin");
        coll.database_id = db;
        coll.is_active = true;
        coll.collection_type = CollectionType::document();
        state
            .credentials
            .catalog()
            .put_collection(db, &coll)
            .expect("put collection");
    }
    let scope = TreeScope::new(db, tenant.as_u64());
    {
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(
            TreeKey::new(db, tenant.as_u64(), "docs"),
            PermissionTreeDef {
                resource_column: "id".to_owned(),
                graph_index: "idx".to_owned(),
                permission_table: "grants".to_owned(),
                levels: DEFAULT_LEVELS.iter().map(|s| (*s).to_owned()).collect(),
                read_level: DEFAULT_READ_LEVEL.to_owned(),
                write_level: DEFAULT_WRITE_LEVEL.to_owned(),
                delete_level: DEFAULT_DELETE_LEVEL.to_owned(),
            },
        );
        cache.put_edge(scope, "d2", "d1");
        cache.put_grant(
            scope,
            &PermissionGrant {
                resource_id: "d1".to_owned(),
                grantee: "regular-user".to_owned(),
                level: "viewer".to_owned(),
                inherited: false,
            },
        );
        let emitted = state
            .authorization_fence
            .emitted_snapshot()
            .unwrap_or_default();
        cache.progress_mut().install_reload(&emitted);
    }

    let plan = PhysicalPlan::Document(DocumentOp::Scan {
        collection: nodedb_types::QualifiedCollection::new(db, "docs"),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        limit: usize::MAX,
        offset: 0,
        sort_keys: Vec::new(),
        distinct: false,
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        prefilter: None,
    });

    let outcome = authorize_for_identity(AuthorizeIdentityRequest {
        state: &state,
        identity: &regular_identity(1),
        database_id: db,
        collection: "docs",
        plan,
        admission: RequestAdmission::AlreadyAdmitted,
        txn_id: None,
        verified_jwt: None,
        session_id: None,
    })
    .await
    .expect("authorize governed scan");

    let CloneCheckedOutcome::Proceed(checked) = outcome else {
        panic!("expected Proceed capability");
    };
    let PhysicalPlan::Document(DocumentOp::Scan { rls_filters, .. }) = checked.plan() else {
        panic!("expected DocumentOp::Scan");
    };
    assert!(
        !rls_filters.is_empty(),
        "permission tree filter must be injected once by authorize_for_identity"
    );
}
