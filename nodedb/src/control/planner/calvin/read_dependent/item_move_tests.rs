use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use nodedb_types::Value;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::auth_lease::LeaseTiming;
use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
use crate::control::security::permission_tree::TreeScope;
use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
use crate::control::security::rls::{PolicyType, RlsPolicy};
use crate::wal::WalManager;

fn move_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("item-move.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

fn regular_identity(tenant: TenantId, db: DatabaseId) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        42,
        "mover",
        tenant,
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(db),
        DatabaseSet::Some(smallvec::smallvec![db]),
    )
}

fn move_tasks(tenant: TenantId, db: DatabaseId, owner: &str) -> (PhysicalTask, PhysicalTask) {
    let src = QualifiedCollection::new(db, "src_kv");
    let dst = QualifiedCollection::new(db, "dst_kv");
    let value = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([(
        "owner".to_string(),
        Value::String(owner.to_string()),
    )])))
    .expect("encode row");
    let delete_task = PhysicalTask {
        tenant_id: tenant,
        vshard_id: crate::types::VShardId::new(0),
        database_id: db,
        plan: PhysicalPlan::Kv(KvOp::Delete {
            collection: src,
            keys: vec![b"item_1".to_vec()],
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let put = PhysicalTask {
        tenant_id: tenant,
        vshard_id: crate::types::VShardId::new(1),
        database_id: db,
        plan: PhysicalPlan::Kv(KvOp::Put {
            collection: dst,
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"item_1".to_vec(),
            value,
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    (delete_task, put)
}

async fn seed_tree(
    state: &SharedState,
    tenant: TenantId,
    db: DatabaseId,
    collection: &str,
    resource: &str,
    level: &str,
) {
    let scope = TreeScope::new(db, tenant.as_u64());
    let mut cache = state.permission_cache.write().await;
    cache.register_tree_def(
        scope.collection(collection),
        PermissionTreeDef {
            resource_column: "id".into(),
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
            level: level.into(),
            inherited: false,
        },
    );
    cache.progress_mut().install_reload(&[]);
}

#[tokio::test]
async fn admit_move_policies_enforces_source_delete_and_dest_write_trees_and_rls() {
    let tenant = TenantId::new(1);
    let db = DatabaseId::DEFAULT;
    let (state, _dir) = move_state();
    let identity = regular_identity(tenant, db);

    // Destination write RLS admits only owner = $auth.username ("mover").
    state
        .rls
        .create_policy(RlsPolicy {
            name: "dst_owner_write".into(),
            collection: QualifiedCollection::new(db, "dst_kv").to_string(),
            display_collection: "dst_kv".into(),
            tenant_id: tenant.as_u64(),
            policy_type: PolicyType::Write,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create policy");

    // Destination violation fails write RLS before tree admission.
    let (mut del, mut bad_put) = move_tasks(tenant, db, "someone_else");
    let rls_err = admit_move_policies(&state, &identity, &mut del, &mut bad_put)
        .await
        .expect_err("violating destination image must be rejected");
    assert!(matches!(rls_err, Error::RejectedAuthz { .. }));

    // Insufficient source delete level (editor < owner) is rejected.
    seed_tree(&state, tenant, db, "src_kv", "r_src", "editor").await;
    seed_tree(&state, tenant, db, "dst_kv", "r_dst", "editor").await;
    let (mut del, mut put) = move_tasks(tenant, db, "mover");
    let src_err = admit_move_policies(&state, &identity, &mut del, &mut put)
        .await
        .expect_err("source delete requires owner level");
    assert!(matches!(
        &src_err,
        Error::RejectedAuthz { resource, .. } if resource.contains("src_kv")
    ));

    // Grant source owner, keep destination viewer (< editor write level) -> rejected.
    // Use a fresh state because PermissionCache grants are scoped per (db, tenant).
    let (dst_state, _dir_dst) = move_state();
    dst_state
        .rls
        .create_policy(RlsPolicy {
            name: "dst_owner_write".into(),
            collection: QualifiedCollection::new(db, "dst_kv").to_string(),
            display_collection: "dst_kv".into(),
            tenant_id: tenant.as_u64(),
            policy_type: PolicyType::Write,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("username".into()),
            }),
            mode: Default::default(),
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .expect("create policy");
    // Destination viewer (< editor write level) on governed dst_kv is rejected
    // even when src_kv is ungoverned (PermissionCache grants are scoped per db/tenant).
    seed_tree(&dst_state, tenant, db, "dst_kv", "r_dst", "viewer").await;
    let (mut del, mut put) = move_tasks(tenant, db, "mover");
    let dst_err = admit_move_policies(&dst_state, &identity, &mut del, &mut put)
        .await
        .expect_err("destination write requires editor level");
    assert!(matches!(
        &dst_err,
        Error::RejectedAuthz { resource, .. } if resource.contains("dst_kv")
    ));

    // Both levels met -> admitted.
    seed_tree(&dst_state, tenant, db, "src_kv", "r_src", "owner").await;
    seed_tree(&dst_state, tenant, db, "dst_kv", "r_dst", "editor").await;
    let (mut del, mut put) = move_tasks(tenant, db, "mover");
    admit_move_policies(&dst_state, &identity, &mut del, &mut put)
        .await
        .expect("source owner + dest editor + conforming RLS must succeed");

    // Lapsed cluster authorization lease fails closed.
    let timing =
        LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1)).expect("timing");
    assert!(state.authorization_fence.install_timing(timing));
    let (mut del, mut put) = move_tasks(tenant, db, "mover");
    let behind = admit_move_policies(&state, &identity, &mut del, &mut put)
        .await
        .expect_err("lapsed cluster lease must fail closed");
    assert!(matches!(behind, Error::AuthorizationStateBehind { .. }));
}

#[test]
fn decode_moved_item_payload_propagates_malformed_msgpack_error() {
    let err = super::super::recon::decode_moved_item_payload(&[0xc1, 0xff, 0x00], b"k")
        .expect_err("malformed payload must fail loudly instead of stripping TTL");
    assert!(matches!(err, Error::Serialization { .. }));
}
