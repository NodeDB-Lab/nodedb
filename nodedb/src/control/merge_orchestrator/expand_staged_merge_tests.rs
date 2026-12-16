// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_physical::physical_plan::document::merge_types::{
    MergeActionOp, MergeClauseKind, MergeClauseOp,
};
use nodedb_physical::physical_plan::{DocumentOp, DocumentPageSource, RowSource};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{
    CollectionKey, DatabaseId, QualifiedCollection, RlsWriteCheck, SystemTimeScope, TenantId,
};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::merge_orchestrator::resolve_arms::{MergeArmOrdinals, ResolvedMergeArms};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{AuthenticatedIdentity, DatabaseSet, Role};
use crate::control::state::SharedState;
use crate::control::target_identity::TargetPk;
use crate::wal::WalManager;

fn test_identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        0,
        "_expand_staged_merge_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

fn make_state(dir: &tempfile::TempDir) -> Arc<SharedState> {
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("expand-staged-merge.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    for name in ["dst", "src"] {
        let c = StoredCollection::stamped_for_test(1, name, "owner");
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &c)
            .expect("put collection");
    }
    state
}

fn merge_task(rls_write_check: RlsWriteCheck) -> PhysicalTask {
    let vshard_id = CollectionKey::from_qualified_str(DatabaseId::DEFAULT, "dst")
        .expect("key")
        .vshard();
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id,
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::Merge {
            target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
            source: RowSource::DocumentPages(DocumentPageSource {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
                offset: 0,
                limit: Some(0),
                column_map: Vec::new(),
            }),
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            clauses: vec![MergeClauseOp {
                kind: MergeClauseKind::Matched,
                extra_predicate: Vec::new(),
                action: MergeActionOp::Delete,
            }],
            returning: None,
            resolved_inserts: None,
            resolved_insert_identities: Vec::new(),
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: SystemTimeScope::Current,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn one_delete_arm() -> ResolvedMergeArms {
    ResolvedMergeArms {
        updates: Vec::new(),
        deletes: vec![(
            "k1".to_string(),
            Some(1),
            nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({"id": "k1"})),
        )],
        inserts: Vec::new(),
        ordinals: MergeArmOrdinals {
            updates: Vec::new(),
            deletes: vec![0],
            inserts: Vec::new(),
        },
    }
}

#[tokio::test]
async fn pending_injection_is_rejected_before_and_during_emit() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = make_state(&dir);
    let id = test_identity();
    let task = merge_task(RlsWriteCheck::pending_injection());

    let resolve_res = resolve_and_emit_merge_ops(&state, &id, TenantId::new(1), &task).await;
    assert!(
        matches!(resolve_res, Err(crate::Error::Internal { .. })),
        "expected Error::Internal from resolve_and_emit_merge_ops, got {resolve_res:?}"
    );

    let target_pk = TargetPk::Field {
        name: "id".to_string(),
        declared: false,
    };
    let mut out = Vec::new();
    let emit_res = emit_arms(
        &state,
        &task,
        "dst",
        &target_pk,
        task.vshard_id,
        one_delete_arm(),
        &mut out,
    )
    .await;
    assert!(
        matches!(emit_res, Err(crate::Error::Internal { .. })),
        "expected Error::Internal from emit_arms, got {emit_res:?}"
    );
    assert!(out.is_empty());
}

#[tokio::test]
async fn emit_arms_stamps_decided_earlier_only_for_predicate_and_keeps_no_policy() {
    let dir = tempfile::tempdir().expect("tempdir");
    let state = make_state(&dir);
    let target_pk = TargetPk::Field {
        name: "id".to_string(),
        declared: false,
    };

    let predicate_task = merge_task(RlsWriteCheck::from_injected(vec![1]));
    let mut predicate_out = Vec::new();
    emit_arms(
        &state,
        &predicate_task,
        "dst",
        &target_pk,
        predicate_task.vshard_id,
        one_delete_arm(),
        &mut predicate_out,
    )
    .await
    .expect("emit_arms with predicate");
    assert_eq!(predicate_out.len(), 1);
    assert!(matches!(
        &predicate_out[0].plan,
        PhysicalPlan::Document(DocumentOp::PointDelete {
            rls_write_check: RlsWriteCheck::DecidedEarlierInRequest,
            ..
        })
    ));

    let no_policy_task = merge_task(RlsWriteCheck::NoPolicyApplies);
    let mut no_policy_out = Vec::new();
    emit_arms(
        &state,
        &no_policy_task,
        "dst",
        &target_pk,
        no_policy_task.vshard_id,
        one_delete_arm(),
        &mut no_policy_out,
    )
    .await
    .expect("emit_arms with NoPolicyApplies");
    assert_eq!(no_policy_out.len(), 1);
    assert!(matches!(
        &no_policy_out[0].plan,
        PhysicalPlan::Document(DocumentOp::PointDelete {
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            ..
        })
    ));
}
