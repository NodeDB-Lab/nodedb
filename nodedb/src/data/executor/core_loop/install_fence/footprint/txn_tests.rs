use nodedb_physical::physical_plan::{DocumentOp, GraphOp, MetaOp};

use super::super::keys::tests::{coll, graph, key, scope};
use super::super::registry::tests::{FakeRegistry, NO_REGISTRY};
use super::*;
use crate::data::executor::core_loop::install_fence::FenceKey;

fn put(name: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointPut {
        collection: coll(name),
        document_id: "d".into(),
        value: Vec::new(),
        surrogate: nodedb_types::Surrogate::new(1),
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
        expected_version: None,
    })
}

fn overlay(txn: u64) -> FenceKey {
    FenceKey::TxnOverlay(TxnId::new(txn))
}

fn class(op: MetaOp, txn: Option<TxnId>) -> Footprint {
    let scope = Scope { txn, ..scope() };
    plan_footprint(&PhysicalPlan::Meta(op), &scope)
}

#[test]
fn a_staged_write_keys_its_collection_and_its_overlay() {
    let stage = MetaOp::StageWrite {
        plan: Box::new(put("a")),
        check_facts: Vec::new(),
    };
    assert_eq!(
        class(stage, Some(TxnId::new(2))),
        Footprint::Keys(vec![key("a"), overlay(2), key("a")])
    );
}

#[test]
fn a_staged_label_set_keys_the_graph() {
    let stage = MetaOp::StageWrite {
        plan: Box::new(PhysicalPlan::Graph(GraphOp::SetNodeLabels {
            node_id: "n".into(),
            labels: vec!["Person".into()],
        })),
        check_facts: Vec::new(),
    };
    assert_eq!(
        class(stage, Some(TxnId::new(2))),
        Footprint::Keys(vec![overlay(2), graph()])
    );
}

#[test]
fn a_resolve_keys_its_transactions_overlay() {
    let resolve = MetaOp::ResolveTxnPart {
        txn_id: TxnId::new(3),
        plans: vec![put("a")],
        part: 0,
        max_part_bytes: 1,
    };
    assert_eq!(
        class(resolve, None),
        Footprint::Keys(vec![key("a"), overlay(3), key("a")])
    );
}

#[test]
fn a_savepoint_keys_its_overlay_alone() {
    let mark = MetaOp::MarkSavepoint {
        txn_id: TxnId::new(4),
        savepoint: 1,
    };
    assert_eq!(class(mark, None), Footprint::Keys(vec![overlay(4)]));
}

/// A registry whose transaction 5 created the columnar engine `m`.
const CREATED: FakeRegistry = FakeRegistry {
    overlay: Some((5, "m")),
    ..NO_REGISTRY
};

#[test]
fn an_overlay_drop_keys_its_overlay_and_the_engines_it_created() {
    let scope = Scope {
        registry: &CREATED,
        ..scope()
    };
    let drop = |txn: u64| {
        plan_footprint(
            &PhysicalPlan::Meta(MetaOp::DropTxnOverlay {
                txn_id: TxnId::new(txn),
            }),
            &scope,
        )
    };
    assert_eq!(drop(5), Footprint::Keys(vec![overlay(5), key("m")]));
    assert_eq!(drop(6), Footprint::Keys(vec![overlay(6)]));
}
