use std::sync::Arc;
use std::time::Duration;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::scan_filter::{FilterOp, ScanFilter};
use crate::control::security::auth_lease::LeaseTiming;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::permission_tree::TreeScope;
use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
use crate::wal::WalManager;

fn probe_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("clone-probes.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

fn probe_identity(tenant: TenantId, db: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "clone-probe-user",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(db),
        DatabaseSet::Some(smallvec::smallvec![db]),
    )
}

async fn seed_probe_tree(
    state: &SharedState,
    tenant: TenantId,
    db: DatabaseId,
    collection: &str,
    resource: &str,
) {
    let scope = TreeScope::new(db, tenant.as_u64());
    let mut cache = state.permission_cache.write().await;
    cache.register_tree_def(
        scope.collection(collection),
        PermissionTreeDef {
            resource_column: "doc_id".into(),
            graph_index: format!("{collection}_tree"),
            permission_table: format!("{collection}_grants"),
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
            resource_id: resource.into(),
            grantee: "42".into(),
            level: "viewer".into(),
            inherited: false,
        },
    );
    cache.progress_mut().install_reload(&[]);
}

#[tokio::test]
async fn with_caller_rls_injects_fenced_permission_tree_into_doc_and_kv_probes() {
    let tenant = TenantId::new(1);
    let db = DatabaseId::new(7);
    let (state, _dir) = probe_state();
    let identity = probe_identity(tenant, db);

    seed_probe_tree(&state, tenant, db, "docs", "doc_allowed").await;
    seed_probe_tree(&state, tenant, db, "kv_src", "kv_allowed").await;

    let doc_plan = with_caller_rls(
        &state,
        &identity,
        tenant,
        db,
        PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(db, "docs"),
            document_id: "doc_hidden".into(),
            surrogate: Some(Surrogate::new(1)),
            pk_bytes: b"doc_hidden".to_vec(),
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        }),
    )
    .await
    .expect("document probe plan must receive permission-tree filter");

    match doc_plan {
        PhysicalPlan::Document(DocumentOp::PointGet { rls_filters, .. }) => {
            let filters: Vec<ScanFilter> =
                zerompk::from_msgpack(&rls_filters).expect("decode doc filters");
            assert!(filters.iter().any(|f| {
                f.field == "doc_id"
                    && matches!(f.op, FilterOp::In)
                    && matches!(&f.value, nodedb_types::Value::Array(vals) if vals.contains(&nodedb_types::Value::String("doc_allowed".into())))
            }));
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    let kv_plan = with_caller_rls(
        &state,
        &identity,
        tenant,
        db,
        PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(db, "kv_src"),
            key: b"k1".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: SystemTimeScope::Current,
        }),
    )
    .await
    .expect("kv probe plan must receive permission-tree filter");

    match kv_plan {
        PhysicalPlan::Kv(KvOp::Get { rls_filters, .. }) => {
            let filters: Vec<ScanFilter> =
                zerompk::from_msgpack(&rls_filters).expect("decode kv filters");
            assert!(filters.iter().any(|f| {
                f.field == "doc_id"
                    && matches!(f.op, FilterOp::In)
                    && matches!(&f.value, nodedb_types::Value::Array(vals) if vals.contains(&nodedb_types::Value::String("kv_allowed".into())))
            }));
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    // Lapsed cluster authorization lease fails closed.
    let timing =
        LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1)).expect("timing");
    assert!(state.authorization_fence.install_timing(timing));
    let behind = with_caller_rls(
        &state,
        &identity,
        tenant,
        db,
        PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(db, "docs"),
            document_id: "doc_allowed".into(),
            surrogate: Some(Surrogate::new(1)),
            pk_bytes: b"doc_allowed".to_vec(),
            rls_filters: Vec::new(),
            system_time: SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        }),
    )
    .await
    .expect_err("lapsed cluster lease must fail closed");
    assert!(matches!(
        behind,
        crate::Error::AuthorizationStateBehind { .. }
    ));
}

fn probe_state_with_side() -> (
    Arc<SharedState>,
    crate::bridge::dispatch::CoreChannelDataSide,
    tempfile::TempDir,
) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("clone-probes-err.wal")).expect("wal"),
    );
    let (dispatcher, mut sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let side = sides.pop().expect("core side");
    (state, side, dir)
}

fn spawn_probe_responder(
    state: Arc<SharedState>,
    mut side: crate::bridge::dispatch::CoreChannelDataSide,
    status: Status,
    error_code: Option<crate::bridge::envelope::ErrorCode>,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        loop {
            while let Ok(req) = side.request_rx.try_pop() {
                side.response_tx
                    .try_push(crate::bridge::dispatch::BridgeResponse {
                        inner: Response {
                            request_id: req.inner.request_id,
                            status,
                            attempt: 1,
                            partial: false,
                            payload: crate::bridge::envelope::Payload::empty(),
                            watermark_lsn: crate::types::Lsn::ZERO,
                            error_code: error_code.clone().map(Box::new),
                            stage_vote: None,
                            read_vshards: crate::types::ReadShards::new(),
                            write_set: Vec::new(),
                            read_surrogates: None,
                        },
                    })
                    .expect("response queue capacity");
            }
            state.poll_and_route_responses();
            tokio::task::yield_now().await;
        }
    })
}

#[tokio::test]
async fn fetch_document_and_kv_rows_propagate_data_plane_errors_instead_of_none() {
    let tenant = TenantId::new(1);
    let db = DatabaseId::new(7);
    let identity = probe_identity(tenant, db);
    let target = ProbeTarget {
        tenant_id: tenant,
        db_id: db,
        collection_qualified: "7/docs",
        txn_id: None,
    };

    let (state, side, _dir) = probe_state_with_side();
    let responder = spawn_probe_responder(
        Arc::clone(&state),
        side,
        Status::Error,
        Some(crate::bridge::envelope::ErrorCode::Internal {
            detail: "disk io error".into(),
        }),
    );
    let doc_err = fetch_target_row(&state, &identity, target, "d1", Some(Surrogate::new(1)))
        .await
        .expect_err("document probe must propagate storage error");
    assert!(matches!(doc_err, crate::Error::DataPlane(_)), "{doc_err:?}");

    let kv_err = fetch_kv_target_value(&state, &identity, target, b"k1")
        .await
        .expect_err("kv probe must propagate storage error");
    assert!(matches!(kv_err, crate::Error::DataPlane(_)), "{kv_err:?}");
    responder.abort();

    // Legitimate `NotFound` remains `Ok(None)`.
    let (state_nf, side_nf, _dir_nf) = probe_state_with_side();
    let responder_nf = spawn_probe_responder(
        Arc::clone(&state_nf),
        side_nf,
        Status::Error,
        Some(crate::bridge::envelope::ErrorCode::NotFound),
    );
    assert_eq!(
        fetch_target_row(&state_nf, &identity, target, "d1", Some(Surrogate::new(1)))
            .await
            .expect("NotFound maps to None"),
        None
    );
    assert_eq!(
        fetch_kv_target_value(&state_nf, &identity, target, b"k1")
            .await
            .expect("kv NotFound maps to None"),
        None
    );
    responder_nf.abort();
}
