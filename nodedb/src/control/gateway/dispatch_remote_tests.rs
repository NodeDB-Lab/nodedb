use super::*;
use nodedb_physical::physical_plan::{MetaOp, PhysicalPlan};

#[test]
fn a_transaction_meta_op_carries_its_route_vshard() {
    let plan = PhysicalPlan::Meta(MetaOp::DropTxnOverlay {
        txn_id: TxnId::new(4),
    });
    assert_eq!(scoped_vshard(&plan, 77).unwrap(), Some(VShardId::new(77)));
}

#[test]
fn a_fanned_plan_carries_no_vshard() {
    let plan = PhysicalPlan::Meta(MetaOp::Checkpoint);
    assert_eq!(scoped_vshard(&plan, 77).unwrap(), None);
}

#[test]
fn an_out_of_range_vshard_is_refused() {
    let plan = PhysicalPlan::Meta(MetaOp::DropTxnOverlay {
        txn_id: TxnId::new(4),
    });
    assert!(scoped_vshard(&plan, u64::from(VShardId::COUNT)).is_err());
}
