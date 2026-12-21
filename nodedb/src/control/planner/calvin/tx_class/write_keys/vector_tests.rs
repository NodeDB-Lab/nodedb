use nodedb_cluster::calvin::types::EngineKeySet;
use nodedb_physical::physical_plan::{PhysicalPlan, VectorOp, VectorWriteTargets};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

use crate::control::planner::calvin::tx_class::build_single_vshard_tx_class;
use crate::types::VShardId;

use super::super::plan::add_plan_write_keys;
use super::super::set::WriteKeys;

fn qualified(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn vector_update(targets: VectorWriteTargets) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectUpdate {
        collection: qualified("vecs"),
        field: "emb".into(),
        targets,
        new_vector: None,
        payload_patch: Vec::new(),
        quantization: Default::default(),
        storage_dtype: Default::default(),
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    })
}

fn vector_delete(targets: VectorWriteTargets) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectDelete {
        collection: qualified("vecs"),
        field: "emb".into(),
        targets,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    })
}

fn build_tx(plan: PhysicalPlan) -> nodedb_cluster::calvin::types::TxClass {
    let task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    build_single_vshard_tx_class(&[task], TenantId::new(1), &[])
        .expect("0-row vector update/delete must build a valid TxClass")
}

#[test]
fn empty_surrogate_targets_lock_whole_collection_and_build_non_empty_tx_class() {
    for plan in [
        vector_update(VectorWriteTargets::Surrogates(Vec::new())),
        vector_delete(VectorWriteTargets::Surrogates(Vec::new())),
    ] {
        let mut keys = WriteKeys::default();
        add_plan_write_keys(&mut keys, &plan).expect("extract write keys");
        let sets = keys.into_key_sets();
        assert!(
            matches!(sets.as_slice(), [EngineKeySet::Collection { .. }]),
            "empty surrogates must lock the whole collection: {sets:?}"
        );
        assert!(
            !sets[0].is_empty(),
            "whole-collection lock keeps write set non-empty"
        );
        let tx_class = build_tx(plan);
        assert!(!tx_class.write_set.is_empty());
        assert!(matches!(
            tx_class.write_set.0.as_slice(),
            [EngineKeySet::Collection { .. }]
        ));
    }
}

#[test]
fn non_empty_surrogate_targets_lock_vector_rows() {
    let plan = vector_delete(VectorWriteTargets::Surrogates(vec![Surrogate::new(7)]));
    let mut keys = WriteKeys::default();
    add_plan_write_keys(&mut keys, &plan).expect("extract write keys");
    let sets = keys.into_key_sets();
    assert!(
        matches!(sets.as_slice(), [EngineKeySet::Vector { surrogates, .. }] if surrogates.as_slice() == [7]),
        "non-empty surrogates must lock individual vector rows: {sets:?}"
    );
}
