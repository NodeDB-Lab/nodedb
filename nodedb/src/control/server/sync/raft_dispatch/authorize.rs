// SPDX-License-Identifier: BUSL-1.1

//! Authorization for sync writes, before any plan reaches Raft or the Data
//! Plane. Both entry points fail closed on an absent identity: a sync write
//! with no authenticated principal has no tenant to be scoped to.

use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::auth_context::AuthContext;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::{
    AuthorizedTask, authorize_collection, authorize_task_set,
};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId, VShardId};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

pub fn authorize_sync_collection(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    collection: &str,
) -> crate::Result<()> {
    let identity = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_collection(
        identity,
        database_id,
        collection,
        Permission::Write,
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)
}

pub fn authorize_sync_task(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    tenant_id: TenantId,
    database_id: DatabaseId,
    vshard_id: VShardId,
    plan: PhysicalPlan,
) -> crate::Result<AuthorizedTask> {
    let identity = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    let task = PhysicalTask {
        tenant_id,
        vshard_id,
        database_id,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let emitter = ArcAuditEmitter(Arc::clone(&state.audit));
    authorize_task_set(
        identity,
        std::slice::from_ref(&task),
        &state.permissions,
        &state.roles,
        &emitter,
    )
    .map_err(crate::Error::from)?
    .into_tasks()
    .into_iter()
    .next()
    .ok_or_else(|| crate::Error::Internal {
        detail: "sync authorization returned no capability".into(),
    })
}

/// Enforce write RLS and fenced permission-tree access on a sync write plan
/// before authorization and Raft or Data-Plane dispatch.
pub(crate) async fn apply_write_policy(
    state: &SharedState,
    tenant_id: TenantId,
    database_id: DatabaseId,
    auth: &AuthContext,
    plan: &mut PhysicalPlan,
) -> crate::Result<()> {
    crate::control::planner::rls_injection::inject_rls_for_single_plan(
        tenant_id.as_u64(),
        database_id,
        plan,
        &state.rls,
        state.credentials.catalog(),
        auth,
    )?;
    let cache = crate::control::security::auth_fence::permission_view(state, tenant_id).await?;
    let res = crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
        tenant_id.as_u64(),
        database_id,
        plan,
        &cache,
        auth,
    );
    drop(cache);
    res
}

/// Apply write RLS and fenced permission-tree checks with caller `auth`,
/// authorize `plan` for `owner`, and propose it. The entry's apply appends
/// the write's redo record on every replica.
pub(crate) async fn authorize_and_dispatch_with_auth(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    auth: &AuthContext,
    owner: crate::control::server::dispatch_utils::RecordOwner,
    mut plan: PhysicalPlan,
) -> crate::Result<Vec<u8>> {
    let resolved = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id: owner.tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    if owner.tenant_id == resolved.tenant_id || resolved.is_superuser {
        apply_write_policy(state, owner.tenant_id, owner.database_id, auth, &mut plan).await?;
    }
    let authorized = authorize_sync_task(
        state,
        Some(resolved),
        owner.tenant_id,
        owner.database_id,
        owner.vshard_id,
        plan,
    )?;
    super::response::dispatch_sync_payload(state, authorized).await
}

/// Resolve a request auth scope for `owner`, apply write RLS and fenced
/// permission-tree checks, authorize `plan` for `owner`, and propose it.
/// The entry's apply appends the write's redo record on every replica.
pub(crate) async fn authorize_and_dispatch(
    state: &SharedState,
    identity: Option<&AuthenticatedIdentity>,
    owner: crate::control::server::dispatch_utils::RecordOwner,
    plan: PhysicalPlan,
) -> crate::Result<Vec<u8>> {
    let resolved = identity.ok_or_else(|| crate::Error::RejectedAuthz {
        tenant_id: owner.tenant_id,
        resource: "authenticated sync identity required".into(),
    })?;
    let scope = crate::control::security::request_scope::RequestAuthScope::for_database(
        resolved,
        state.auth_stores(),
        owner.database_id,
    )?;
    authorize_and_dispatch_with_auth(state, identity, scope.auth(), owner, plan).await
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;
    use std::time::Duration;

    use nodedb_physical::physical_plan::{
        ColumnarInsertIntent, ColumnarOp, KvOp, SpatialOp, TextOp, VectorOp,
    };
    use nodedb_types::geometry::{Geometry, SridGeometry};
    use nodedb_types::value::Value;
    use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

    use super::*;
    use crate::bridge::dispatch::Dispatcher;
    use crate::control::security::auth_lease::LeaseTiming;
    use crate::control::security::identity::{AuthMethod, DatabaseSet, Role};
    use crate::control::security::permission_tree::TreeScope;
    use crate::control::security::permission_tree::types::{PermissionGrant, PermissionTreeDef};
    use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
    use crate::control::security::rls::{PolicyType, RlsPolicy};
    use crate::wal::WalManager;

    const TENANT: TenantId = TenantId::new(1);
    const DB: DatabaseId = DatabaseId::DEFAULT;

    fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
        let dir = tempfile::tempdir().expect("tempdir");
        let wal = Arc::new(
            WalManager::open_for_testing(&dir.path().join("sync-authz.wal")).expect("wal"),
        );
        let (dispatcher, _sides) = Dispatcher::new(1, 64);
        let state = SharedState::new(dispatcher, wal).expect("state");
        (state, dir)
    }

    fn regular_auth() -> (AuthenticatedIdentity, AuthContext) {
        let identity = AuthenticatedIdentity::new_regular(
            42,
            "alice",
            TENANT,
            AuthMethod::Trust,
            vec![Role::ReadWrite],
            Some(DB),
            DatabaseSet::Some(smallvec::smallvec![DB]),
        );
        let mut auth = AuthContext::from_identity(&identity, "sync-authz-test".into());
        auth.database_id = Some(DB);
        (identity, auth)
    }

    async fn seed_tree_async(state: &SharedState, collection: &str, grant_level: Option<&str>) {
        let def = PermissionTreeDef {
            resource_column: "id".into(),
            graph_index: "tree_idx".into(),
            permission_table: "grants".into(),
            levels: ["none", "viewer", "commenter", "editor", "owner"]
                .iter()
                .map(|l| (*l).to_owned())
                .collect(),
            read_level: "viewer".into(),
            write_level: "editor".into(),
            delete_level: "owner".into(),
        };
        let scope = TreeScope::new(DB, TENANT.as_u64());
        let mut cache = state.permission_cache.write().await;
        cache.register_tree_def(scope.collection(collection), def);
        if let Some(level) = grant_level {
            cache.put_grant(
                scope,
                &PermissionGrant {
                    resource_id: "doc_1".into(),
                    grantee: "42".into(),
                    level: level.into(),
                    inherited: false,
                },
            );
        }
        cache.progress_mut().install_reload(&[]);
    }

    fn seed_write_rls(state: &SharedState, collection: &str) {
        state
            .rls
            .create_policy(RlsPolicy {
                name: format!("{collection}_owner_write"),
                collection: QualifiedCollection::new(DB, collection).to_string(),
                display_collection: collection.into(),
                tenant_id: TENANT.as_u64(),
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
            .expect("create write policy");
    }

    fn vec_insert(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Vector(VectorOp::Insert {
            collection: QualifiedCollection::new(DB, collection),
            vector: vec![1.0, 2.0],
            dim: 2,
            field_name: "emb".into(),
            surrogate: Surrogate::new(1),
            pk_bytes: Some(b"doc_1".to_vec()),
            provenance: None,
        })
    }

    fn vec_delete(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Vector(VectorOp::DeleteBySurrogate {
            collection: QualifiedCollection::new(DB, collection),
            surrogate: Some(Surrogate::new(1)),
            field_name: "emb".into(),
            provenance: None,
        })
    }

    fn fts_insert(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Text(TextOp::FtsIndexDoc {
            collection: QualifiedCollection::new(DB, collection),
            surrogate: Surrogate::new(1),
            fields: vec![("body".into(), "hello".into())],
            provenance: None,
        })
    }

    fn fts_delete(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Text(TextOp::FtsDeleteDoc {
            collection: QualifiedCollection::new(DB, collection),
            surrogate: Some(Surrogate::new(1)),
            provenance: None,
        })
    }

    fn spatial_insert(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Spatial(SpatialOp::Insert {
            collection: QualifiedCollection::new(DB, collection),
            field: "loc".into(),
            surrogate: Surrogate::new(1),
            geometry: SridGeometry::wgs84(Geometry::point(1.0, 2.0)),
            provenance: None,
        })
    }

    fn spatial_delete(collection: &str) -> PhysicalPlan {
        PhysicalPlan::Spatial(SpatialOp::Delete {
            collection: QualifiedCollection::new(DB, collection),
            field: "loc".into(),
            surrogate: Some(Surrogate::new(1)),
            provenance: None,
        })
    }

    fn columnar_insert(collection: &str, owner: &str) -> PhysicalPlan {
        let row = Value::Object(HashMap::from([(
            "owner".to_string(),
            Value::String(owner.to_string()),
        )]));
        let payload =
            nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("encode columnar");
        PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: QualifiedCollection::new(DB, collection),
            payload,
            format: "msgpack".into(),
            intent: ColumnarInsertIntent::Insert,
            on_conflict_updates: Vec::new(),
            surrogates: vec![Surrogate::new(1)],
            schema_bytes: Vec::new(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
        })
    }

    fn kv_put(collection: &str, owner: &str) -> PhysicalPlan {
        let row = Value::Object(HashMap::from([(
            "owner".to_string(),
            Value::String(owner.to_string()),
        )]));
        PhysicalPlan::Kv(KvOp::Put {
            collection: QualifiedCollection::new(DB, collection),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            value: nodedb_types::value_to_msgpack(&row).expect("encode kv"),
            ttl_ms: 0,
            surrogate: Surrogate::new(1),
            rls_write_check: RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        })
    }

    #[tokio::test]
    async fn apply_write_policy_enforces_permission_tree_across_sync_engines() {
        let (_identity, auth) = regular_auth();

        for grant in [None, Some("viewer")] {
            let (state, _dir) = test_state();
            seed_tree_async(&state, "pt_col", grant).await;
            for mut plan in [
                vec_insert("pt_col"),
                fts_insert("pt_col"),
                spatial_insert("pt_col"),
                columnar_insert("pt_col", "alice"),
                kv_put("pt_col", "alice"),
            ] {
                let err = apply_write_policy(&state, TENANT, DB, &auth, &mut plan)
                    .await
                    .expect_err("write without editor level must be refused");
                assert!(matches!(err, crate::Error::RejectedAuthz { .. }), "{err:?}");
            }
        }

        let (edit_state, _dir_edit) = test_state();
        seed_tree_async(&edit_state, "pt_edit", Some("editor")).await;
        for mut plan in [
            vec_insert("pt_edit"),
            fts_insert("pt_edit"),
            spatial_insert("pt_edit"),
            columnar_insert("pt_edit", "alice"),
            kv_put("pt_edit", "alice"),
        ] {
            apply_write_policy(&edit_state, TENANT, DB, &auth, &mut plan)
                .await
                .expect("editor level must admit sync writes");
        }

        for mut plan in [
            vec_delete("pt_edit"),
            fts_delete("pt_edit"),
            spatial_delete("pt_edit"),
            PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
                collection: QualifiedCollection::new(DB, "pt_edit"),
                pks: vec![Value::String("k1".into())],
                expected_versions: Vec::new(),
                system_from: None,
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                provenance: None,
                returning: None,
                rls_filters: Vec::new(),
            }),
        ] {
            let err = apply_write_policy(&edit_state, TENANT, DB, &auth, &mut plan)
                .await
                .expect_err("delete without owner level must be refused");
            assert!(matches!(err, crate::Error::RejectedAuthz { .. }), "{err:?}");
        }

        let (own_state, _dir_own) = test_state();
        seed_tree_async(&own_state, "pt_own", Some("owner")).await;
        for mut plan in [
            vec_delete("pt_own"),
            fts_delete("pt_own"),
            spatial_delete("pt_own"),
            PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
                collection: QualifiedCollection::new(DB, "pt_own"),
                pks: vec![Value::String("k1".into())],
                expected_versions: Vec::new(),
                system_from: None,
                rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
                provenance: None,
                returning: None,
                rls_filters: Vec::new(),
            }),
        ] {
            apply_write_policy(&own_state, TENANT, DB, &auth, &mut plan)
                .await
                .expect("owner level must admit sync deletes");
        }
    }

    #[tokio::test]
    async fn apply_write_policy_enforces_write_rls_and_fails_closed_on_lapsed_lease() {
        let (state, _dir) = test_state();
        let (_identity, auth) = regular_auth();

        for name in ["rls_col", "rls_kv", "rls_vec", "rls_fts", "rls_sp"] {
            seed_write_rls(&state, name);
        }
        seed_tree_async(&state, "plain_sync", Some("editor")).await;

        let bad_col_err = apply_write_policy(
            &state,
            TENANT,
            DB,
            &auth,
            &mut columnar_insert("rls_col", "bob"),
        )
        .await
        .expect_err("violating columnar sync insert must be refused");
        assert!(matches!(bad_col_err, crate::Error::RejectedAuthz { .. }));

        let mut good_col = columnar_insert("rls_col", "alice");
        apply_write_policy(&state, TENANT, DB, &auth, &mut good_col)
            .await
            .expect("conforming columnar sync insert must pass");
        assert!(matches!(
            good_col,
            PhysicalPlan::Columnar(ColumnarOp::Insert { rls_write_check, .. })
                if !rls_write_check.is_pending_injection()
        ));

        let bad_kv_err =
            apply_write_policy(&state, TENANT, DB, &auth, &mut kv_put("rls_kv", "bob"))
                .await
                .expect_err("violating kv sync put must be refused");
        assert!(matches!(bad_kv_err, crate::Error::RejectedAuthz { .. }));
        apply_write_policy(&state, TENANT, DB, &auth, &mut kv_put("rls_kv", "alice"))
            .await
            .expect("conforming kv sync put must pass");

        for mut plan in [
            vec_insert("rls_vec"),
            fts_insert("rls_fts"),
            spatial_insert("rls_sp"),
        ] {
            let err = apply_write_policy(&state, TENANT, DB, &auth, &mut plan)
                .await
                .expect_err("bodyless sync index write under write RLS must refuse");
            assert!(matches!(err, crate::Error::PolicyUnenforceable { .. }));
        }

        let timing = LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1))
            .expect("timing");
        assert!(state.authorization_fence.install_timing(timing));
        let behind = apply_write_policy(&state, TENANT, DB, &auth, &mut vec_insert("plain_sync"))
            .await
            .expect_err("lapsed cluster authorization lease must fail closed");
        assert!(
            matches!(behind, crate::Error::AuthorizationStateBehind { .. }),
            "expected AuthorizationStateBehind, got {behind:?}"
        );
    }
}
