use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

use super::fetch_old_row;

fn regular_identity(database_id: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "trigger-reader",
        TenantId::new(7),
        AuthMethod::Trust,
        vec![Role::Custom("trigger_observer".into())],
        Some(database_id),
        DatabaseSet::Some(smallvec::smallvec![database_id]),
    )
}

#[tokio::test]
async fn fetch_old_row_denies_unreadable_collection_before_lookup_or_dispatch() {
    let directory = tempfile::tempdir().expect("create trigger hook test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("trigger-hook.wal"))
            .expect("open trigger hook test WAL"),
    );
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 1);
    let state = SharedState::new(dispatcher, wal).expect("construct trigger hook state");
    let database_id = DatabaseId::new(17);
    let identity = regular_identity(database_id);
    let mut auth = AuthContext::from_identity(&identity, "trigger-hook-session".into());
    auth.database_id = Some(database_id);
    let collection = "orders";
    let document_id = "order-42";
    let initial_hwm = state
        .surrogate_registry
        .read()
        .expect("read surrogate registry")
        .current_hwm();

    let error = fetch_old_row(
        &state,
        &identity,
        database_id,
        &auth,
        &nodedb_types::QualifiedCollection::new(database_id, collection),
        document_id,
        None,
    )
    .await
    .expect_err("custom role without READ grant must not fetch OLD row");

    assert!(matches!(
        error,
        crate::Error::RejectedAuthz { tenant_id, resource }
            if tenant_id == TenantId::new(7)
                && resource == "permission denied: user 'trigger-reader' lacks Read permission on 'orders'"
    ));
    assert_eq!(
        state
            .surrogate_registry
            .read()
            .expect("read surrogate registry")
            .current_hwm(),
        initial_hwm,
        "authorization denial must not allocate a surrogate"
    );
    assert_eq!(
        state
            .surrogate_assigner
            .lookup_bound(
                nodedb_types::CollectionKey::from_bare(database_id, collection),
                identity.tenant_id,
                document_id.as_bytes()
            )
            .expect("inspect surrogate binding after denial"),
        None,
        "authorization denial must not create a surrogate binding"
    );
    assert!(
        data_sides.remove(0).request_rx.try_pop().is_err(),
        "authorization denial must not dispatch an OLD-row read"
    );
}

#[tokio::test]
async fn fetch_old_row_rejects_misaligned_auth_context_before_authorization() {
    let directory = tempfile::tempdir().expect("create trigger hook test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("trigger-hook.wal"))
            .expect("open trigger hook test WAL"),
    );
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 1);
    let state = SharedState::new(dispatcher, wal).expect("construct trigger hook state");
    let database_id = DatabaseId::new(17);
    let identity = regular_identity(database_id);
    let mut auth = AuthContext::from_identity(&identity, "trigger-hook-session".into());
    auth.database_id = Some(DatabaseId::new(18));
    let initial_hwm = state
        .surrogate_registry
        .read()
        .expect("read surrogate registry")
        .current_hwm();

    let error = fetch_old_row(
        &state,
        &identity,
        database_id,
        &auth,
        &nodedb_types::QualifiedCollection::new(database_id, "orders"),
        "order-42",
        None,
    )
    .await
    .expect_err("misaligned auth context must be rejected before authorization");

    assert!(matches!(
        error,
        crate::Error::RejectedAuthz { tenant_id, resource }
            if tenant_id == TenantId::new(7)
                && resource == "OLD-row fetch auth context is not aligned to the selected database"
    ));
    assert_eq!(
        state
            .surrogate_registry
            .read()
            .expect("read surrogate registry")
            .current_hwm(),
        initial_hwm,
        "misaligned context must not allocate a surrogate"
    );
    assert!(
        state.audit.lock().expect("read audit log").is_empty(),
        "context rejection must occur before collection authorization"
    );
    assert!(
        data_sides.remove(0).request_rx.try_pop().is_err(),
        "context rejection must not dispatch an OLD-row read"
    );
}

#[tokio::test]
async fn fetch_old_row_enforces_fenced_permission_tree_on_point_get() {
    use std::time::Duration;

    use crate::bridge::envelope::{Payload, PhysicalPlan, Response, Status};
    use crate::control::security::auth_lease::LeaseTiming;
    use crate::control::security::permission_tree::TreeScope;
    use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};

    let directory = tempfile::tempdir().expect("create trigger hook tree directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("trigger-hook-pt.wal"))
            .expect("open trigger hook test WAL"),
    );
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 4);
    let state = SharedState::new(dispatcher, wal).expect("construct trigger hook state");
    let database_id = DatabaseId::new(17);
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "trigger-reader",
        TenantId::new(7),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(database_id),
        DatabaseSet::Some(smallvec::smallvec![database_id]),
    );
    let mut auth = AuthContext::from_identity(&identity, "trigger-hook-pt-session".into());
    auth.database_id = Some(database_id);
    let collection = nodedb_types::QualifiedCollection::new(database_id, "orders");
    let key = nodedb_types::CollectionKey::from_bare(database_id, "orders");
    state
        .surrogate_assigner
        .assign_bound(key, identity.tenant_id, b"order-42")
        .await
        .expect("bind test surrogate");

    let scope = TreeScope::new(database_id, identity.tenant_id.as_u64());
    {
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(
            scope.collection("orders"),
            PermissionTreeDef {
                resource_column: "doc_id".into(),
                graph_index: "orders_tree".into(),
                permission_table: "orders_grants".into(),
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
                resource_id: "allowed_doc".into(),
                grantee: "42".into(),
                level: "viewer".into(),
                inherited: false,
            },
        );
        cache.progress_mut().install_reload(&[]);
    }

    let mut ds = data_sides.remove(0);
    let responder_state = Arc::clone(&state);
    let responder = tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(req) = ds.request_rx.try_pop() {
                let plan = req.inner.plan.clone();
                responder_state.tracker.complete(Response {
                    request_id: req.inner.request_id,
                    status: Status::Ok,
                    attempt: 0,
                    partial: false,
                    payload: Payload::empty(),
                    watermark_lsn: crate::types::Lsn::new(1),
                    read_vshards: crate::types::ReadShards::new(),
                    error_code: None,
                    stage_vote: None,
                    write_set: Vec::new(),
                    read_surrogates: None,
                });
                return (plan, ds);
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for PointGet dispatch"
            );
            tokio::task::yield_now().await;
        }
    });

    let row = fetch_old_row(
        &state,
        &identity,
        database_id,
        &auth,
        &collection,
        "order-42",
        None,
    )
    .await
    .expect("OLD-row read with tree filter should succeed");
    assert!(row.is_empty());
    let (plan, mut ds) = responder.await.expect("responder joins");
    match plan {
        PhysicalPlan::Document(super::DocumentOp::PointGet { rls_filters, .. }) => {
            let filters: Vec<crate::bridge::scan_filter::ScanFilter> =
                zerompk::from_msgpack(&rls_filters).expect("decode injected permission filters");
            assert!(
                filters.iter().any(|f| f.field == "doc_id"),
                "PointGet must carry injected permission-tree filter: {filters:?}"
            );
        }
        other => panic!("unexpected plan: {other:?}"),
    }

    // Lapsed cluster authorization lease fails closed before any Data Plane dispatch.
    let timing =
        LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1)).expect("timing");
    assert!(state.authorization_fence.install_timing(timing));
    let behind = fetch_old_row(
        &state,
        &identity,
        database_id,
        &auth,
        &collection,
        "order-42",
        None,
    )
    .await
    .expect_err("lapsed cluster authorization lease must refuse OLD-row read");
    assert!(
        matches!(behind, crate::Error::AuthorizationStateBehind { .. }),
        "expected AuthorizationStateBehind, got {behind:?}"
    );
    assert!(
        ds.request_rx.try_pop().is_err(),
        "lapsed-lease refusal must not dispatch to Data Plane"
    );
}

#[tokio::test]
async fn fetch_old_row_propagates_error_status_instead_of_empty_row() {
    use std::time::Duration;

    use crate::bridge::envelope::{Payload, Response, Status};

    let directory = tempfile::tempdir().expect("create trigger hook error directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&directory.path().join("trigger-hook-err.wal"))
            .expect("open trigger hook test WAL"),
    );
    let (dispatcher, mut data_sides) = Dispatcher::new(1, 2);
    let state = SharedState::new(dispatcher, wal).expect("construct trigger hook state");
    let database_id = DatabaseId::new(17);
    let identity = AuthenticatedIdentity::new_regular(
        42,
        "trigger-reader",
        TenantId::new(7),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(database_id),
        DatabaseSet::Some(smallvec::smallvec![database_id]),
    );
    let mut auth = AuthContext::from_identity(&identity, "trigger-hook-err-session".into());
    auth.database_id = Some(database_id);
    let collection = nodedb_types::QualifiedCollection::new(database_id, "orders");
    let key = nodedb_types::CollectionKey::from_bare(database_id, "orders");
    state
        .surrogate_assigner
        .assign_bound(key, identity.tenant_id, b"order-err")
        .await
        .expect("bind test surrogate");

    let mut ds = data_sides.remove(0);
    let responder_state = Arc::clone(&state);
    let responder = tokio::spawn(async move {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if let Ok(req) = ds.request_rx.try_pop() {
                responder_state.tracker.complete(Response {
                    request_id: req.inner.request_id,
                    status: Status::Error,
                    attempt: 0,
                    partial: false,
                    payload: Payload::empty(),
                    watermark_lsn: crate::types::Lsn::new(1),
                    read_vshards: crate::types::ReadShards::new(),
                    error_code: Some(crate::bridge::envelope::ErrorCode::DeadlineExceeded.into()),
                    stage_vote: None,
                    write_set: Vec::new(),
                    read_surrogates: None,
                });
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for PointGet dispatch"
            );
            tokio::task::yield_now().await;
        }
    });

    let err = fetch_old_row(
        &state,
        &identity,
        database_id,
        &auth,
        &collection,
        "order-err",
        None,
    )
    .await
    .expect_err("error status must not be treated as absent row");
    responder.await.expect("responder joins");
    assert!(
        matches!(err, crate::Error::DeadlineExceeded { .. }),
        "the read keeps its typed cause: {err:?}"
    );
}

#[test]
fn patch_task_with_mutated_fields_preserves_typed_values() {
    use std::collections::HashMap;

    use crate::bridge::envelope::PhysicalPlan;
    use nodedb_physical::physical_plan::{DocumentOp, UpdateValue};
    use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
    use nodedb_types::{NdbDateTime, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

    let ts = NdbDateTime::parse("2024-01-01 02:00:00").expect("valid timestamp");
    let dec: rust_decimal::Decimal = "123456789012345678.95".parse().expect("valid decimal");
    let uuid = "550e8400-e29b-41d4-a716-446655440000".to_string();

    let mut original = HashMap::new();
    original.insert("id".to_string(), Value::String("b1".into()));
    original.insert("d".to_string(), Value::Decimal(dec));
    original.insert("ts".to_string(), Value::NaiveDateTime(ts));
    original.insert("u".to_string(), Value::Uuid(uuid.clone()));
    original.insert("tag".to_string(), Value::String("raw".into()));
    let body = nodedb_types::value_to_document_body(&Value::Object(original))
        .expect("encode original typed body");

    let mut task = PhysicalTask {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: crate::types::VShardId::new(0),
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "tbef"),
            document_id: "b1".into(),
            value: body,
            if_absent: false,
            surrogate: Surrogate::new(1),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_time: Default::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };

    let mut before = HashMap::new();
    before.insert("id".to_string(), Value::String("b1".into()));
    before.insert("d".to_string(), Value::String(dec.to_string()));
    before.insert("ts".to_string(), Value::String(ts.to_iso8601()));
    before.insert("u".to_string(), Value::String(uuid.clone()));
    before.insert("tag".to_string(), Value::String("raw".into()));

    let mut mutated = before.clone();
    mutated.insert("tag".to_string(), Value::String("ok".into()));

    super::patch_task_with_mutated_fields(&mut task, &before, &mutated)
        .expect("patch PointInsert with BEFORE mutation");

    let PhysicalPlan::Document(DocumentOp::PointInsert { value, .. }) = &task.plan else {
        panic!("expected PointInsert");
    };
    let decoded = crate::data::executor::response_codec::decode_row_body(value)
        .expect("decode patched document body");
    assert_eq!(decoded.get("d"), Some(&Value::Decimal(dec)));
    assert_eq!(decoded.get("ts"), Some(&Value::NaiveDateTime(ts)));
    assert_eq!(decoded.get("u"), Some(&Value::Uuid(uuid.clone())));
    assert_eq!(decoded.get("tag"), Some(&Value::String("ok".into())));

    // PointUpdate literal assignments keep typed Decimal/Timestamp/Uuid values.
    let mut update_task = PhysicalTask {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: crate::types::VShardId::new(0),
        plan: PhysicalPlan::Document(DocumentOp::PointUpdate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "tbef"),
            document_id: "b1".into(),
            surrogate: Some(Surrogate::new(1)),
            pk_bytes: b"b1".to_vec(),
            updates: Vec::new(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: Some("id".into()),
            valid_time: Default::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let updated_dec: rust_decimal::Decimal = "123456789012345679.00".parse().expect("decimal");
    let mut update_before = HashMap::new();
    update_before.insert("d".to_string(), Value::Decimal(dec));
    update_before.insert("u".to_string(), Value::Uuid(uuid.clone()));
    let mut update_mutated = update_before.clone();
    update_mutated.insert("d".to_string(), Value::Decimal(updated_dec));
    update_mutated.insert("ts".to_string(), Value::NaiveDateTime(ts));
    let new_uuid = "660e8400-e29b-41d4-a716-446655440000".to_string();
    update_mutated.insert("u".to_string(), Value::Uuid(new_uuid.clone()));

    super::patch_task_with_mutated_fields(&mut update_task, &update_before, &update_mutated)
        .expect("patch PointUpdate with BEFORE mutation");

    let PhysicalPlan::Document(DocumentOp::PointUpdate { updates, .. }) = &update_task.plan else {
        panic!("expected PointUpdate");
    };
    let by_name: HashMap<&str, Value> = updates
        .iter()
        .map(|(k, rhs)| match rhs {
            UpdateValue::Literal(bytes) => (
                k.as_str(),
                nodedb_types::value_from_msgpack(bytes).expect("decode literal"),
            ),
            UpdateValue::Expr(_) => panic!("expected literal update for {k}"),
        })
        .collect();
    assert_eq!(by_name.get("d"), Some(&Value::Decimal(updated_dec)));
    assert_eq!(by_name.get("ts"), Some(&Value::NaiveDateTime(ts)));
    assert_eq!(by_name.get("u"), Some(&Value::Uuid(new_uuid)));
}

#[test]
fn classify_dml_write_preserves_typed_new_fields() {
    use std::collections::HashMap;

    use crate::bridge::envelope::PhysicalPlan;
    use nodedb_physical::physical_plan::DocumentOp;
    use nodedb_types::{NdbDateTime, QualifiedCollection, RlsWriteCheck, Surrogate, Value};

    let ts = NdbDateTime::parse("2024-01-01 02:00:00").expect("valid timestamp");
    let dec: rust_decimal::Decimal = "123456789012345678.95".parse().expect("valid decimal");
    let uuid = "550e8400-e29b-41d4-a716-446655440000".to_string();

    let mut row = HashMap::new();
    row.insert("id".to_string(), Value::String("r1".into()));
    row.insert("d".to_string(), Value::Decimal(dec));
    row.insert("ts".to_string(), Value::NaiveDateTime(ts));
    row.insert("u".to_string(), Value::Uuid(uuid.clone()));
    let body = nodedb_types::value_to_document_body(&Value::Object(row))
        .expect("encode typed document body");

    let plan = PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "s_t"),
        document_id: "r1".into(),
        value: body,
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        valid_time: Default::default(),
    });
    let info = super::classify_dml_write(&plan).expect("classify PointInsert");
    let new_fields = info.new_fields.expect("NEW fields");
    assert_eq!(new_fields.get("d"), Some(&Value::Decimal(dec)));
    assert_eq!(new_fields.get("ts"), Some(&Value::NaiveDateTime(ts)));
    assert_eq!(new_fields.get("u"), Some(&Value::Uuid(uuid)));
}
