use super::*;

fn truncate_task() -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(3),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::Truncate {
            collection: nodedb_types::QualifiedCollection::from_stored(
                DatabaseId::DEFAULT,
                "c".to_string(),
            )
            .expect("bare name"),
            restart_identity: false,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
        }),
        post_set_op: nodedb_physical::physical_task::PostSetOp::None,
        txn_id: None,
    }
}

/// A zero-net settlement ships no balance task. Its TRUNCATE on one vShard
/// still builds a transaction that carries the settlement read.
#[test]
fn a_truncate_on_one_vshard_carries_its_settlement_read() {
    use crate::control::server::shared::session::read_set::{EngineTag, ReadKey, ReadSetEntry};
    let read = ReadSetEntry {
        engine: EngineTag::Document,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: "c".to_string(),
        key: ReadKey::Predicate,
        observed_at: Some(42),
        home: None,
    };
    let tx_class = build_single_vshard_tx_class(&[truncate_task()], TenantId::new(1), &[read])
        .expect("a one-vShard TRUNCATE transaction class");
    assert_eq!(tx_class.versioned_reads.len(), 1);
}

#[test]
fn only_a_truncate_is_a_truncate() {
    let task = truncate_task();
    assert!(is_truncate(&task.plan));
    let share = PhysicalPlan::Graph(GraphOp::TruncateEdges {
        collection: nodedb_types::QualifiedCollection::from_stored(
            DatabaseId::DEFAULT,
            "c".to_string(),
        )
        .expect("bare name"),
        vshard: 1,
    });
    assert!(!is_truncate(&share));
}

/// A TRUNCATE carries one edge share per vShard, each on the vShard it
/// names, so the transaction's participants are every vShard.
#[test]
fn a_truncate_carries_one_edge_share_per_vshard() {
    let task = truncate_task();
    let collection =
        nodedb_types::QualifiedCollection::from_stored(DatabaseId::DEFAULT, "c".to_string())
            .expect("bare name");
    let shares = edge_share_tasks(&task, &collection);
    assert_eq!(shares.len(), nodedb_cluster::routing::VSHARD_COUNT as usize);
    for (vshard, share) in (0u32..).zip(&shares) {
        assert_eq!(share.vshard_id, VShardId::new(vshard));
        assert!(matches!(
            &share.plan,
            PhysicalPlan::Graph(GraphOp::TruncateEdges { vshard: named, .. }) if *named == vshard
        ));
    }
    let mut submission = vec![task];
    submission.extend(shares);
    let tx_class = build_single_vshard_tx_class(&submission, TenantId::new(1), &[])
        .expect("a TRUNCATE transaction class");
    assert_eq!(
        tx_class.participating_vshards().len(),
        nodedb_cluster::routing::VSHARD_COUNT as usize
    );
}
