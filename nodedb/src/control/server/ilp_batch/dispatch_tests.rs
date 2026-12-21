use super::flush_authenticated_ilp_batch;
use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::control::state::SharedState;

use crate::control::security::audit::NoopAuditEmitter;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet};
use crate::control::security::permission::PermissionStore;
use crate::control::security::role::RoleStore;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;
use nodedb_physical::physical_plan::{PhysicalPlan, TimeseriesOp};
use nodedb_types::Surrogate;

fn identity(database_id: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "ingester",
        TenantId::new(9),
        AuthMethod::ApiKey,
        Vec::new(),
        Some(database_id),
        DatabaseSet::Some(smallvec::smallvec![database_id]),
    )
}

fn grant_write(permissions: &PermissionStore, collection: &str) {
    let target = format!("collection:7:9:{collection}");
    permissions
        .grant(
            &target,
            "user:ingester",
            crate::control::security::identity::Permission::Write,
            "admin",
            None,
        )
        .expect("in-memory grant succeeds");
}

/// A batch for a mirror writes no row and creates no collection for its
/// measurement.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_batch_for_a_mirror_writes_nothing() {
    let cluster = crate::control::cluster::test_one_node::boot_with(|_| {}).await;
    let database_id = DatabaseId::new(7);
    cluster
        .state
        .mirror
        .fence
        .mark_read_only_for_test(database_id, "mirror_db");

    let result = flush_authenticated_ilp_batch(
        &cluster.state,
        &identity(database_id),
        database_id,
        "127.0.0.1:9009",
        "cpu value=1i\n",
    )
    .await;

    // ILP has no per-line answer: the connection ends with this error, so
    // the protocol carries no code to assert.
    assert!(
        matches!(&result, Err(crate::Error::MirrorReadOnly { database }) if database == "mirror_db"),
        "a mirror refuses the batch with its typed error: {result:?}"
    );
    assert!(
        cluster
            .state
            .credentials
            .catalog()
            .get_collection(database_id, 9, "cpu")
            .expect("read catalog collection projection")
            .is_none(),
        "a refused batch must not create a collection"
    );
    cluster.shutdown().await;
}

#[tokio::test]
async fn authenticated_flush_rejects_unwritable_measurement_before_dispatch_or_catalog_projection()
{
    let directory = tempfile::tempdir().expect("create ILP batch test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("ilp-batch.wal"))
            .expect("open ILP batch test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = Arc::new(SharedState::new(dispatcher, wal).expect("construct ILP batch state"));
    let database_id = DatabaseId::new(7);

    let error = flush_authenticated_ilp_batch(
        &state,
        &identity(database_id),
        database_id,
        "127.0.0.1:9009",
        "cpu value=1i\n",
    )
    .await
    .expect_err("regular identity without write permission is rejected during preflight");

    assert!(matches!(
        error,
        crate::Error::BadRequest { detail } if detail == "ILP batch rejected"
    ));
    assert!(
        state
            .credentials
            .catalog()
            .get_collection(database_id, 9, "cpu")
            .expect("read catalog collection projection")
            .is_none(),
        "early authorization denial must not create a collection/schema projection"
    );
}

/// The line-protocol listener builds its physical tasks itself instead of
/// going through the SQL planner, so it runs the row-level-security
/// injection pass explicitly. A write policy that refuses an `INSERT`
/// into a collection also refuses an ILP batch into the same collection
/// under the same identity.
///
/// The policy here names an `$auth` field the identity does not carry, so
/// the pass fails closed and refuses before dispatch — an outcome only the
/// injection pass can produce, which makes this a test
/// of the pass being called rather than of anything downstream.
#[tokio::test]
async fn ilp_ingest_runs_the_row_level_security_injection_pass() {
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::rls::{PolicyType, RlsPolicy};

    let directory = tempfile::tempdir().expect("create ILP RLS test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("ilp-rls.wal"))
            .expect("open ILP RLS test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = Arc::new(SharedState::new(dispatcher, wal).expect("construct ILP RLS state"));
    let database_id = DatabaseId::new(7);
    grant_write(&state.permissions, "cpu");
    state
        .rls
        .create_policy(RlsPolicy {
            name: "cpu_owner".into(),
            // Seeded straight into the store, so it must carry the key the
            // DDL writes: qualified for a non-default database.
            collection: nodedb_types::QualifiedCollection::new(database_id, "cpu").to_string(),
            display_collection: "cpu".into(),
            tenant_id: 9,
            policy_type: PolicyType::Write,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("nonexistent_field".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create ILP write policy");

    let error = flush_authenticated_ilp_batch(
        &state,
        &identity(database_id),
        database_id,
        "127.0.0.1:9009",
        "cpu,owner=mallory value=1i\n",
    )
    .await
    .expect_err("an unresolvable policy must refuse the batch before dispatch");

    assert!(
        matches!(error, crate::Error::RejectedAuthz { .. }),
        "the refusal must come from the RLS pass, got {error:?}"
    );
}

#[tokio::test]
async fn ilp_ingest_enforces_fenced_permission_tree_and_fails_closed_on_lapsed_lease() {
    use std::time::Duration;

    use crate::control::security::auth_lease::LeaseTiming;
    use crate::control::security::permission_tree::TreeScope;
    use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};

    let directory = tempfile::tempdir().expect("create ILP tree test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("ilp-tree.wal"))
            .expect("open ILP tree test WAL"),
    );
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 64);
    let state = Arc::new(SharedState::new(dispatcher, wal).expect("construct ILP tree state"));
    let database_id = DatabaseId::new(7);
    grant_write(&state.permissions, "cpu");

    let scope = TreeScope::new(database_id, 9);
    {
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(
            scope.collection("cpu"),
            PermissionTreeDef {
                resource_column: "id".into(),
                graph_index: "cpu_tree".into(),
                permission_table: "cpu_grants".into(),
                levels: ["none", "viewer", "commenter", "editor", "owner"]
                    .iter()
                    .map(|l| (*l).to_owned())
                    .collect(),
                read_level: "viewer".into(),
                write_level: "editor".into(),
                delete_level: "owner".into(),
            },
        );
        cache.put_grant(
            scope,
            &PermissionGrant {
                resource_id: "host-1".into(),
                grantee: "7".into(),
                level: "viewer".into(),
                inherited: false,
            },
        );
        cache.progress_mut().install_reload(&[]);
    }

    // Viewer grant is below write level ("editor") -> refused before dispatch.
    let denied = flush_authenticated_ilp_batch(
        &state,
        &identity(database_id),
        database_id,
        "127.0.0.1:9009",
        "cpu value=1i\n",
    )
    .await
    .expect_err("insufficient permission-tree level must refuse ILP batch");
    assert!(
        matches!(&denied, crate::Error::RejectedAuthz { resource, .. } if resource.contains("permission tree")),
        "expected permission-tree refusal, got {denied:?}"
    );

    // Lapsed cluster authorization lease fails closed before dispatch.
    let timing =
        LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1)).expect("timing");
    assert!(state.authorization_fence.install_timing(timing));
    let behind = flush_authenticated_ilp_batch(
        &state,
        &identity(database_id),
        database_id,
        "127.0.0.1:9009",
        "cpu value=1i\n",
    )
    .await
    .expect_err("lapsed cluster lease must fail closed");
    assert!(
        matches!(behind, crate::Error::AuthorizationStateBehind { .. }),
        "expected AuthorizationStateBehind, got {behind:?}"
    );
    assert!(
        data_sides.remove(0).request_rx.try_pop().is_err(),
        "denied ILP batches must never dispatch to Data Plane"
    );
}

// ── Risk gate. ILP is the shared ingest door for native line protocol,
//    OTLP, and Prometheus remote write, so what happens here happens to
//    all three. ─────────────────────────────────────────────────────────

/// Build ingest state whose risk scorer is configured, not merely present.
fn risk_state(
    risk: crate::control::security::risk::RiskConfig,
) -> (Arc<SharedState>, tempfile::TempDir) {
    let directory = tempfile::tempdir().expect("create ILP risk test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("ilp-risk.wal"))
            .expect("open ILP risk test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state =
        SharedState::new_with_risk_config(dispatcher, wal, risk).expect("construct ILP risk state");
    (state, directory)
}

fn rejection_reason(error: &crate::Error) -> String {
    match error {
        crate::Error::RejectedAuthz { resource, .. } => resource.clone(),
        other => panic!("expected an authz rejection, got {other:?}"),
    }
}

/// With scoring enabled and every score inside the allow band, an ingest
/// batch must pass the admission gate and fail only on its own merits —
/// here, the missing write grant that preflight refuses.
///
/// The sender's address reaches this scope, so the gate has a score to
/// enforce and does not fail closed when `[auth.risk]` is on.
#[tokio::test]
async fn scored_ingest_passes_the_admission_gate_instead_of_failing_closed() {
    let (state, _dir) = risk_state(crate::control::security::risk::RiskConfig {
        enabled: true,
        allow_threshold: 1.0,
        deny_threshold: 2.0,
        ..Default::default()
    });
    let database_id = DatabaseId::new(7);

    let error = flush_authenticated_ilp_batch(
        &state,
        &identity(database_id),
        database_id,
        "10.0.0.7:9009",
        "cpu value=1i\n",
    )
    .await
    .expect_err("the batch still has no write grant");

    assert!(
        matches!(&error, crate::Error::BadRequest { detail } if detail == "ILP batch rejected"),
        "an in-band sender must reach preflight, got {error:?}"
    );
}

/// The score is the sender's, not a constant: the same request is refused
/// by risk policy once the deny band covers it — a verdict only reachable
/// when the address was actually scored.
#[tokio::test]
async fn deny_band_ingest_is_refused_by_the_risk_gate() {
    let (state, _dir) = risk_state(crate::control::security::risk::RiskConfig {
        enabled: true,
        allow_threshold: -1.0,
        deny_threshold: 0.0,
        ..Default::default()
    });
    let database_id = DatabaseId::new(7);
    grant_write(&state.permissions, "cpu");

    let error = flush_authenticated_ilp_batch(
        &state,
        &identity(database_id),
        database_id,
        "10.0.0.7:9009",
        "cpu value=1i\n",
    )
    .await
    .expect_err("a deny-band sender must be refused");

    assert_eq!(rejection_reason(&error), "denied by risk policy");
}

/// A flush that meets a descriptor drain waits it out. It takes its lease
/// at the version the draining DDL commits, so the batch still reaches
/// Calvin and the connection survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn batch_leases_retry_through_a_descriptor_drain() {
    use crate::control::security::catalog::StoredCollection;
    use nodedb_cluster::{DescriptorId, DescriptorKind, DrainOwner};

    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = Arc::clone(&cluster.state);
    let database_id = DatabaseId::DEFAULT;
    let mut collection = StoredCollection::stamped_for_test(9, "cpu", "admin");
    collection.database_id = database_id;
    collection.collection_type = nodedb_types::CollectionType::timeseries("ts", "1h");
    collection.fields = vec![
        ("ts".to_owned(), "BIGINT TIME_KEY".to_owned()),
        ("value".to_owned(), "BIGINT".to_owned()),
    ];
    crate::control::catalog_entry::apply::collection::put(&collection, state.credentials.catalog())
        .expect("store the collection at version 1");
    let descriptor = DescriptorId::new(database_id.as_u64(), 9, DescriptorKind::Collection, "cpu");
    {
        let _gate = state
            .lease_admission_gate
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        state.lease_drain.install_start(
            descriptor.clone(),
            DrainOwner::Ddl,
            1,
            nodedb_types::Hlc::new(u64::MAX, 0),
            state.node_id,
        );
    }
    let groups = vec![super::IlpMeasurementBatch {
        measurement: "cpu".into(),
        raw_lines: vec!["cpu value=1i 1000".into()],
        catalog_time_column: None,
        catalog_fields: Vec::new(),
    }];
    let tasks =
        super::build_ilp_calvin_tasks(TenantId::new(9), database_id, &groups).expect("tasks");

    let refused = crate::control::server::shared::clone_write::write_lease(
        &state,
        tasks[0].tenant_id,
        tasks[0].database_id,
        &tasks[0].plan,
    )
    .await;
    assert!(
        matches!(refused, Err(crate::Error::RetryableSchemaChanged { .. })),
        "one attempt is refused while the drain holds"
    );

    // The DDL commits version 2 and ends its drain while the flush waits.
    let mut altered = collection.clone();
    altered.descriptor_version = 2;
    let ddl = {
        let state = Arc::clone(&state);
        let descriptor = descriptor.clone();
        tokio::spawn(async move {
            tokio::time::sleep(std::time::Duration::from_millis(80)).await;
            crate::control::catalog_entry::apply::collection::put(
                &altered,
                state.credentials.catalog(),
            )
            .expect("store the collection at version 2");
            state.lease_drain.install_end(&descriptor, &DrainOwner::Ddl);
            state.lease_drain.settle();
        })
    };

    let leases = super::acquire_batch_write_leases(&state, &tasks)
        .await
        .expect("the batch takes its leases once the drain ends");
    ddl.await.expect("the DDL task completes");
    assert_eq!(leases.len(), tasks.len());
    let held = state
        .lookup_lease_for_self(&descriptor)
        .expect("the batch holds the collection's lease");
    assert_eq!(held.version, 2, "the lease pins the committed version");

    drop(leases);
    drop(state);
    cluster.shutdown().await;
}

#[test]
fn schema_projection_slot_admits_exactly_one_merge_at_a_time() {
    // The bound that keeps ingest from queueing merge tasks behind a
    // metadata DDL lock that admits a single holder.
    let first = super::SCHEMA_PROJECTION_SLOT
        .try_acquire()
        .expect("the first merge takes the only slot");
    assert!(
        super::SCHEMA_PROJECTION_SLOT.try_acquire().is_err(),
        "a second concurrent merge must be refused, not queued"
    );
    drop(first);
    assert!(
        super::SCHEMA_PROJECTION_SLOT.try_acquire().is_ok(),
        "the slot must be reusable once the in-flight merge finishes"
    );
}

#[test]
fn accepted_count_is_preflighted_row_total_not_task_count() {
    let groups = vec![
        super::IlpMeasurementBatch {
            measurement: "cpu".into(),
            raw_lines: vec!["cpu value=1i".into(), "cpu value=2i".into()],
            catalog_time_column: None,
            catalog_fields: Vec::new(),
        },
        super::IlpMeasurementBatch {
            measurement: "mem".into(),
            raw_lines: vec!["mem value=3i".into()],
            catalog_time_column: None,
            catalog_fields: Vec::new(),
        },
    ];
    assert_eq!(super::preflighted_row_count(&groups).expect("count"), 3);
}

#[test]
fn task_builder_is_deterministic_and_uses_overlay_tokens() {
    let permissions = PermissionStore::new();
    grant_write(&permissions, "cpu");
    grant_write(&permissions, "mem");
    let database_id = DatabaseId::new(7);
    let groups = super::super::preflight::preflight_ilp_batch(
        &identity(database_id),
        database_id,
        "mem value=1i\ncpu value=2i\ncpu value=3i\n",
        &permissions,
        &RoleStore::new(),
        &NoopAuditEmitter,
    )
    .expect("preflight");
    let tasks =
        super::build_ilp_calvin_tasks(TenantId::new(9), database_id, &groups).expect("tasks");
    assert_eq!(tasks.len(), 2);
    let PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection,
        payload,
        format,
        wal_lsn,
        surrogates,
        rls_write_check,
        ..
    }) = &tasks[0].plan
    else {
        panic!("timeseries task")
    };
    assert_eq!(collection.as_str(), "7/cpu");
    assert_eq!(format, "ilp-msgpack");
    assert_eq!(*wal_lsn, None);
    assert!(
        rls_write_check.is_pending_injection(),
        "the builder must leave the predicate to the injection pass"
    );
    assert_eq!(surrogates, &vec![Surrogate::new(1), Surrogate::new(2)]);
    assert_eq!(
        zerompk::from_msgpack::<Vec<String>>(payload).expect("payload"),
        vec!["cpu value=2i", "cpu value=3i"]
    );
    assert_eq!(tasks[0].tenant_id, TenantId::new(9));
    assert_eq!(tasks[0].database_id, database_id);
    assert_eq!(
        tasks[0].vshard_id,
        nodedb_types::CollectionKey::from_bare(database_id, "cpu").vshard()
    );
}
