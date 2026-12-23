use super::*;
use nodedb_physical::physical_plan::{KvOp, MetaOp};
use nodedb_types::QualifiedCollection;

fn kv_put() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

#[test]
fn a_scoped_request_reaches_exactly_its_owning_core() {
    let stage = PhysicalPlan::Meta(MetaOp::StageWrite {
        plan: Box::new(kv_put()),
        check_facts: Vec::new(),
    });
    assert_eq!(
        route_received_plan(&stage, Some(VShardId::new(41))).unwrap(),
        ReceivedRoute::OwningCore(VShardId::new(41))
    );
    let resolve = PhysicalPlan::Meta(MetaOp::ResolveTxnPart {
        txn_id: TxnId::new(3),
        plans: vec![kv_put()],
        part: 0,
        max_part_bytes: 1024,
    });
    assert_eq!(
        route_received_plan(&resolve, Some(VShardId::new(7))).unwrap(),
        ReceivedRoute::OwningCore(VShardId::new(7))
    );
}

#[test]
fn an_unscoped_request_fans_across_every_core() {
    assert_eq!(
        route_received_plan(&kv_put(), None).unwrap(),
        ReceivedRoute::AllCores
    );
}

#[test]
fn a_scoped_plan_without_its_vshard_is_refused() {
    let drop = PhysicalPlan::Meta(MetaOp::DropTxnOverlay {
        txn_id: TxnId::new(3),
    });
    assert!(matches!(
        route_received_plan(&drop, None),
        Err(crate::Error::Internal { .. })
    ));
}

#[test]
fn a_vshard_on_an_unscoped_plan_is_refused() {
    assert!(matches!(
        route_received_plan(&kv_put(), Some(VShardId::new(1))),
        Err(crate::Error::Internal { .. })
    ));
}
