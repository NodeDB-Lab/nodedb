use super::*;
use crate::control::server::shared::session::read_set::{EngineTag, ReadKey, ReadPoint};
use crate::types::{DatabaseId, VShardId};
use nodedb_cluster::calvin::types::TxnIdWire;
use nodedb_physical::physical_plan::{DocumentOp, GraphOp, PhysicalPlan};
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::{CollectionKey, Surrogate};

fn task(collection: &str, surrogate: u32) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: CollectionKey::from_bare(DatabaseId::DEFAULT, collection).vshard(),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, collection),
            document_id: format!("d{surrogate}"),
            surrogate: Surrogate::new(surrogate),
            value: Vec::new(),
            if_absent: false,
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn read(collection: &str) -> ReadSetEntry {
    ReadSetEntry {
        engine: EngineTag::Document,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: collection.to_owned(),
        key: ReadKey::Point {
            repr: ReadPoint::Surrogate(1),
        },
        observed_at: None,
        home: None,
    }
}

fn distinct_collection(from: &str) -> String {
    let home = CollectionKey::from_bare(DatabaseId::DEFAULT, from).vshard();
    (0..1024)
        .map(|index| format!("atomic_{index}"))
        .find(|candidate| CollectionKey::from_bare(DatabaseId::DEFAULT, candidate).vshard() != home)
        .expect("test routing domain must contain more than one vShard")
}

fn distinct_key_pair() -> (String, String) {
    let first = "graph_src".to_owned();
    let first_home = VShardId::from_key(first.as_bytes());
    let second = (0..1024)
        .map(|index| format!("graph_dst_{index}"))
        .find(|candidate| VShardId::from_key(candidate.as_bytes()) != first_home)
        .expect("test routing domain must contain more than one vShard");
    (first, second)
}

fn edge_task(src_id: String, dst_id: String) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::from_key(src_id.as_bytes()),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Graph(GraphOp::EdgePut {
            collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "edges"),
            src_id,
            label: "links".to_owned(),
            dst_id,
            edge_id: String::new(),
            properties: Vec::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn admission_rejects_empty_task_set() {
    let error =
        admit_strict_atomic_tasks(&[], TenantId::new(1), TxnDispatchPosition::Autocommit, &[])
            .expect_err("empty strict atomic task set must fail");
    assert!(matches!(error, crate::Error::BadRequest { .. }));
}

#[test]
fn admission_rejects_mid_block_single_and_multi_participant_sets() {
    let single = [task("single", 1)];
    let second_collection = distinct_collection("single");
    let multi = [task("single", 1), task(&second_collection, 2)];
    for tasks in [&single[..], &multi[..]] {
        let error = admit_strict_atomic_tasks(
            tasks,
            TenantId::new(1),
            TxnDispatchPosition::MidBlockStatement,
            &[],
        )
        .expect_err("mid-block strict atomic task set must fail");
        assert!(matches!(
            error,
            crate::Error::CrossShardInExplicitTransaction
        ));
    }
}

#[test]
fn admission_builds_single_and_multi_document_sets_and_preserves_read_widening() {
    let first = task("single", 1);
    let second_collection = distinct_collection("single");
    let second = task(&second_collection, 2);

    let single = admit_strict_atomic_tasks(
        std::slice::from_ref(&first),
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[],
    )
    .expect("single participant must build through the universal constructor");
    assert_eq!(single.participating_vshards().len(), 1);

    let multi = admit_strict_atomic_tasks(
        &[first.clone(), second],
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[],
    )
    .expect("multi participant must build through the universal constructor");
    assert!(multi.participating_vshards().len() >= 2);

    let widened = admit_strict_atomic_tasks(
        &[first],
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[read(&second_collection)],
    )
    .expect("a single-write-vShard batch must preserve read widening");
    assert!(
        widened.participating_vshards().len() >= 2,
        "the full read set must still widen the atomic transaction participants"
    );
    assert_eq!(
        widened.versioned_reads.len(),
        1,
        "the read-only participant must retain its OCC observation"
    );
}

#[test]
fn admission_derives_both_graph_edge_write_homes() {
    let (src_id, dst_id) = distinct_key_pair();
    let src_home = VShardId::from_key(src_id.as_bytes());
    let dst_home = VShardId::from_key(dst_id.as_bytes());
    assert_ne!(src_home, dst_home);

    let transaction = admit_strict_atomic_tasks(
        &[edge_task(src_id, dst_id)],
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[],
    )
    .expect("a dual-home graph edge must build as one atomic task set");

    assert_eq!(transaction.participating_vshards().len(), 2);
    assert!(transaction.participating_vshards().contains(&src_home));
    assert!(transaction.participating_vshards().contains(&dst_home));
}

#[test]
fn admission_preserves_database_checks() {
    let mut other_database_task = task("single", 2);
    other_database_task.database_id = DatabaseId::new(7);
    let error = admit_strict_atomic_tasks(
        &[task("single", 1), other_database_task],
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[],
    )
    .expect_err("cross-database tasks must fail");
    assert!(matches!(error, crate::Error::BadRequest { .. }));

    let mut foreign_read = read("single");
    foreign_read.database_id = DatabaseId::new(7);
    let error = admit_strict_atomic_tasks(
        &[task("single", 1)],
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[foreign_read],
    )
    .expect_err("cross-database reads must fail");
    assert!(matches!(error, crate::Error::BadRequest { .. }));
}

#[test]
fn legacy_multi_shard_admission_rejects_mid_block_before_mode_branch() {
    for mode in [
        CrossShardTxnMode::Strict,
        CrossShardTxnMode::BestEffortNonAtomic,
    ] {
        let error = admit_legacy_multi_shard_dispatch(mode, TxnDispatchPosition::MidBlockStatement)
            .expect_err("legacy mid-block multi-shard dispatch must reject before mode handling");
        assert!(matches!(
            error,
            crate::Error::CrossShardInExplicitTransaction
        ));
    }

    let error = admit_legacy_multi_shard_dispatch(
        CrossShardTxnMode::BestEffortNonAtomic,
        TxnDispatchPosition::Autocommit,
    )
    .expect_err("best-effort legacy dispatch retains its prior internal rejection");
    assert!(matches!(error, crate::Error::Internal { .. }));
}

#[test]
fn selected_transaction_class_preserves_lock_owner() {
    let owner = TxnIdWire {
        epoch: 4,
        position: 2,
    };
    let mut tx = admit_strict_atomic_tasks(
        &[task("single", 1)],
        TenantId::new(1),
        TxnDispatchPosition::Autocommit,
        &[],
    )
    .expect("single participant must build");
    tx.set_lock_owner(Some(owner));
    assert_eq!(tx.lock_owner, Some(owner));
}
