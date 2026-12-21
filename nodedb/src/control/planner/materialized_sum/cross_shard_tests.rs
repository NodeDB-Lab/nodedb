use std::sync::Arc;

use super::*;
use nodedb_physical::physical_plan::ResolvedSumTarget;
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::Surrogate;

use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::{MaterializedSumDef, StoredCollection};
use crate::types::VShardId;
use crate::wal::WalManager;

const TENANT: TenantId = TenantId::new(7);
const DB: DatabaseId = DatabaseId::DEFAULT;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("msum-cs.wal")).expect("open wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");
    let catalog = state.credentials.catalog();
    let mut target = StoredCollection::stamped_for_test(TENANT.as_u64(), "accounts", "tester");
    target.materialized_sums.push(MaterializedSumDef {
        target_collection: "accounts".to_string(),
        target_column: "balance".to_string(),
        source_collection: "entries".to_string(),
        join_column: "account_id".to_string(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".to_string()),
    });
    catalog.put_collection(DB, &target).expect("target");
    catalog
        .put_collection(
            DB,
            &StoredCollection::stamped_for_test(TENANT.as_u64(), "entries", "tester"),
        )
        .expect("source");
    state.materialized_sum_index.invalidate();
    (state, dir)
}

fn entry_body(account_id: &str, amount: i64) -> Vec<u8> {
    let map = rmpv::Value::Map(vec![
        (
            rmpv::Value::String("account_id".into()),
            rmpv::Value::String(account_id.into()),
        ),
        (
            rmpv::Value::String("amount".into()),
            rmpv::Value::Integer(amount.into()),
        ),
    ]);
    let mut buf = Vec::new();
    rmpv::encode::write_value(&mut buf, &map).expect("encode body");
    buf
}

fn batch_insert_task(if_absent: bool, target_surrogate: Surrogate) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TENANT,
        vshard_id: VShardId::new(0),
        database_id: DB,
        plan: PhysicalPlan::Document(DocumentOp::BatchInsert {
            collection: nodedb_types::QualifiedCollection::new(DB, "entries"),
            documents: vec![
                ("e1".to_string(), entry_body("acc-1", 25)),
                ("e2".to_string(), entry_body("acc-1", 15)),
            ],
            if_absent,
            surrogates: vec![Surrogate::new(901), Surrogate::new(902)],
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: vec![ResolvedSumTarget::new(
                "accounts",
                "acc-1",
                target_surrogate,
            )],
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_times: vec![Default::default(); 2],
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn batch_insert_if_absent_skips_cross_shard_credit() {
    let (state, _dir) = test_state();
    assert_ne!(
        nodedb_types::CollectionKey::from_bare(DB, "entries").vshard(),
        nodedb_types::CollectionKey::from_bare(DB, "accounts").vshard(),
        "entries and accounts must reside on different vShards"
    );

    let target_surrogate = Surrogate::new(500);

    let mut tasks_absent = vec![batch_insert_task(true, target_surrogate)];
    append_cross_shard_balance_tasks(&state, &mut tasks_absent, TENANT, DB)
        .expect("cross shard pass succeeds for if_absent BatchInsert");
    assert_eq!(tasks_absent.len(), 1, "no ApplyBalanceDelta task appended");
    match &tasks_absent[0].plan {
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            deferred_sum_targets,
            ..
        }) => assert!(
            deferred_sum_targets.is_empty(),
            "if_absent BatchInsert must not defer balance folding"
        ),
        other => panic!("unexpected plan: {other:?}"),
    }

    let mut tasks_normal = vec![batch_insert_task(false, target_surrogate)];
    append_cross_shard_balance_tasks(&state, &mut tasks_normal, TENANT, DB)
        .expect("cross shard pass succeeds for normal BatchInsert");
    assert_eq!(tasks_normal.len(), 2, "expected ApplyBalanceDelta task");
    match &tasks_normal[0].plan {
        PhysicalPlan::Document(DocumentOp::BatchInsert {
            deferred_sum_targets,
            ..
        }) => assert_eq!(deferred_sum_targets, &vec!["accounts".to_string()]),
        other => panic!("unexpected plan: {other:?}"),
    }
    assert!(matches!(
        &tasks_normal[1].plan,
        PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta { delta, .. }) if delta == "40"
    ));
}
