// SPDX-License-Identifier: BUSL-1.1

//! `TRANSFER_ITEM` across two vShards, as one read-dependent Calvin
//! transaction.
//!
//! The item leaves the source collection's vShard and arrives at the
//! destination collection's vShard with the bytes it held at the source.
//! The destination write depends on a row of another vShard, so:
//!
//! 1. The coordinator reads the item at its source owner.
//! 2. It plans a delete of the item at the source and a put of the same
//!    bytes at the destination, and submits them as one transaction whose
//!    passive read is the item, with the bytes it read as the expected value.
//! 3. Under the transaction's locks the source vShard reads the item again
//!    and broadcasts it to both active vShards through their data-group logs.
//!    Each votes `PredictionDrift` when the item moved, and the coordinator
//!    reads again and resubmits. An item gone at the source ends the move
//!    with `NotFound`.
//!
//! Both halves commit, or neither does.

use std::collections::BTreeMap;

use nodedb_cluster::calvin::types::{EngineKeySet, PassiveReadKeyId, SortedVec};
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{CollectionKey, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::recon::read_kv_row;
use crate::Error;
use crate::bridge::envelope::ErrorCode;
use crate::control::cluster::calvin::executor::ollp::error::OllpError;
use crate::control::planner::calvin::dependent_recon_finish::finish_committed;
use crate::control::planner::calvin::{
    DependentOutcome, DependentRetryArgs, PassiveReads, build_read_dependent_tx_class,
    predicate_class, run_dependent_with_retry, submit_calvin_routed_assign,
};
use crate::control::planner::rls_injection::inject_rls_for_single_plan;
use crate::control::security::audit::ArcAuditEmitter;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::security::request_scope::RequestAuthScope;
use crate::control::server::shared::authorization::authorize_task_set;
use crate::control::server::shared::session::StatementDeadline;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// One item move between collections on two vShards.
pub struct CrossShardItemMove {
    pub tenant_id: TenantId,
    pub database_id: DatabaseId,
    pub source_collection: QualifiedCollection,
    pub dest_collection: QualifiedCollection,
    /// The item's key at the source.
    pub item_key: Vec<u8>,
    /// The item's key at the destination.
    pub dest_key: Vec<u8>,
    /// The moved row's identity at the destination.
    pub surrogate: Surrogate,
    /// The source collection's compiled write policy, decided against the
    /// row the move removes.
    pub source_rls_write_check: RlsWriteCheck,
}

/// Move the item of `mv` across its two vShards as one read-dependent
/// Calvin transaction, for `identity`.
///
/// Returns once both halves committed. An item absent at the source ends
/// the move with `ErrorCode::NotFound`, as a same-vShard move does. A write
/// policy of the destination that refuses the item's bytes refuses the move
/// before anything is submitted.
pub async fn move_item_across_shards(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    mv: CrossShardItemMove,
) -> crate::Result<()> {
    let registry = state
        .calvin_completion_registry
        .get()
        .ok_or(Error::SequencerUnavailable)?;
    let orchestrator = state
        .ollp_orchestrator
        .get()
        .ok_or(Error::SequencerUnavailable)?;
    let source_vshard =
        CollectionKey::from_qualified_str(mv.database_id, mv.source_collection.as_str())?.vshard();
    let dest_vshard =
        CollectionKey::from_qualified_str(mv.database_id, mv.dest_collection.as_str())?.vshard();

    let delete_task = PhysicalTask {
        tenant_id: mv.tenant_id,
        vshard_id: source_vshard,
        database_id: mv.database_id,
        plan: PhysicalPlan::Kv(KvOp::Delete {
            collection: mv.source_collection.clone(),
            keys: vec![mv.item_key.clone()],
            rls_write_check: mv.source_rls_write_check.clone(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let put_task = |value: Vec<u8>| PhysicalTask {
        tenant_id: mv.tenant_id,
        vshard_id: dest_vshard,
        database_id: mv.database_id,
        plan: PhysicalPlan::Kv(KvOp::Put {
            collection: mv.dest_collection.clone(),
            // Resolved from the catalog when the class is submitted.
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::pending(),
            key: mv.dest_key.clone(),
            value,
            ttl_ms: 0,
            surrogate: mv.surrogate,
            rls_write_check: RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    let passive_keys = BTreeMap::from([(
        source_vshard.as_u32(),
        vec![EngineKeySet::Kv {
            collection: mv.source_collection.as_str().to_owned(),
            keys: SortedVec::new(vec![mv.item_key.clone()]),
        }],
    )]);
    let item_row = PassiveReadKeyId::kv(mv.source_collection.clone(), mv.item_key.clone());
    let class_hash = predicate_class(
        &format!("TRANSFER_ITEM TO {}", mv.dest_collection.as_str()),
        mv.source_collection.as_str(),
    );
    let tenant_id = mv.tenant_id;
    let source = &mv;
    // Copy: it captures only references.
    let read_item = move || async move {
        read_kv_row(
            state,
            source.tenant_id,
            source.database_id,
            &source.source_collection,
            &source.item_key,
        )
        .await?
        .ok_or(Error::DataPlane(ErrorCode::NotFound))
    };

    let submit = |item: &Vec<u8>| {
        let item = item.clone();
        let mut delete_task = delete_task.clone();
        let passive_keys = passive_keys.clone();
        let item_row = item_row.clone();
        let mut put = put_task(item.clone());
        async move {
            admit_move_policies(state, identity, &mut delete_task, &mut put)
                .await
                .map_err(|e| OllpError::Terminal(Box::new(e)))?;
            // Each attempt's tasks pass the authorization boundary as the
            // capability they are submitted under.
            let emitter = ArcAuditEmitter(std::sync::Arc::clone(&state.audit));
            let tasks: Vec<PhysicalTask> = authorize_task_set(
                identity,
                &[delete_task, put],
                &state.permissions,
                &state.roles,
                &emitter,
            )
            .map_err(|e| OllpError::Terminal(Box::new(e.into())))?
            .into_tasks()
            .into_iter()
            .map(|task| task.into_physical_task())
            .collect();
            let reads = PassiveReads {
                keys: passive_keys,
                expected: BTreeMap::from([(item_row, Some(item))]),
            };
            orchestrator
                .submit_with_retry_via(
                    class_hash,
                    tenant_id,
                    || {
                        build_read_dependent_tx_class(&tasks, tenant_id, reads.clone())
                            .map(Some)
                            .map_err(|e| OllpError::Terminal(Box::new(e)))
                    },
                    |tx_class| async move {
                        submit_calvin_routed_assign(state, tx_class)
                            .await
                            .map_err(|e| OllpError::Retryable(Box::new(e)))
                    },
                )
                .await
        }
    };

    let initial_item = read_item().await?;
    let outcome = run_dependent_with_retry(DependentRetryArgs {
        registry,
        orchestrator,
        predicate_class_hash: class_hash,
        deadline: StatementDeadline::of_statement(state).tokio_instant(),
        ollp_max_retries: u32::from(orchestrator.ollp_max_retries()),
        initial_predicted: initial_item,
        submit,
        rescan: read_item,
    })
    .await?;
    let (txn_id, ack_results) = match outcome {
        DependentOutcome::Committed {
            txn_id,
            ack_results,
        } => (txn_id, ack_results),
        DependentOutcome::NoOp => {
            return Err(Error::Internal {
                detail: "a cross-shard TRANSFER_ITEM submitted no transaction".to_owned(),
            });
        }
    };
    // The applied responses of the two writes are counts the move does not
    // report. Draining them keeps the sidecar from holding them. The drain
    // reads only the plans' collections and kinds.
    finish_committed(
        state,
        &[delete_task, put_task(Vec::new())],
        txn_id,
        &ack_results,
    )
    .await?;
    Ok(())
}

/// Run the destination's write policy over the item's bytes in `put`, and
/// enforce fenced permission-tree checks on both halves (`delete_task` deletes
/// from source; `put` writes to destination).
async fn admit_move_policies(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    delete_task: &mut PhysicalTask,
    put: &mut PhysicalTask,
) -> crate::Result<()> {
    let scope = RequestAuthScope::for_database(identity, state.auth_stores(), put.database_id)?;
    inject_rls_for_single_plan(
        put.tenant_id.as_u64(),
        put.database_id,
        &mut put.plan,
        &state.rls,
        state.credentials.catalog(),
        scope.auth(),
    )?;
    let cache = crate::control::security::auth_fence::permission_view(state, put.tenant_id).await?;
    let res = crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
        delete_task.tenant_id.as_u64(),
        delete_task.database_id,
        &mut delete_task.plan,
        &cache,
        scope.auth(),
    )
    .and_then(|()| {
        crate::control::planner::rls_injection::inject_permission_tree_for_single_plan(
            put.tenant_id.as_u64(),
            put.database_id,
            &mut put.plan,
            &cache,
            scope.auth(),
        )
    });
    drop(cache);
    res
}

#[cfg(test)]
mod tests {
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
        let timing = LeaseTiming::from_raft(Duration::from_millis(2), Duration::from_millis(1))
            .expect("timing");
        assert!(state.authorization_fence.install_timing(timing));
        let (mut del, mut put) = move_tasks(tenant, db, "mover");
        let behind = admit_move_policies(&state, &identity, &mut del, &mut put)
            .await
            .expect_err("lapsed cluster lease must fail closed");
        assert!(matches!(behind, Error::AuthorizationStateBehind { .. }));
    }
}
