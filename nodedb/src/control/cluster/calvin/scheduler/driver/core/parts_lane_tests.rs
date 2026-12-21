use std::sync::Arc;

use nodedb_cluster::calvin::CalvinCompletionRegistry;
use nodedb_cluster::calvin::types::{
    MultiPartPlans, PartStreamId, SequencedTxn, TxnIdWire, VShardParts,
};
use nodedb_physical::physical_plan::wire as plan_wire;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::QualifiedCollection;

use super::*;
use crate::control::cluster::calvin::scheduler::driver::core::test_support::{
    build_test_scheduler_with_data_side, make_local_write_txn, test_coll_vshard,
};
use crate::types::DatabaseId;

fn truncate_plan() -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "test_coll"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    })
}

/// The header of a one-part txn at `(epoch, 0)` targeting the
/// `test_coll` vShard.
fn one_part_header(epoch: u64) -> SequencedTxn {
    let mut txn = make_local_write_txn(epoch, 0);
    txn.epoch_vshard_txn_count = 1;
    let class = std::sync::Arc::make_mut(&mut txn.tx_class);
    class.plans = Vec::new();
    class.multi_part = Some(MultiPartPlans {
        stream: PartStreamId { node: 1, seq: 1 },
        part_count: 1,
        total_tasks: 1,
        user_write: true,
        client_write: true,
        edge_write: false,
        per_vshard: vec![VShardParts {
            vshard: test_coll_vshard(),
            parts: 1,
        }],
    });
    txn
}

/// With the gate closed at the backlog bound, a txn waiting for its
/// part still receives it through the lane, and stages. A new txn read
/// with it is held, unprocessed, until the gate opens.
#[tokio::test]
async fn a_closed_gate_lets_an_awaited_part_through_and_holds_new_txns() {
    let (mut scheduler, _dir, _data_side) = build_test_scheduler_with_data_side(
        test_coll_vshard(),
        CalvinCompletionRegistry::new_detached(),
    );
    let (input_tx, input_rx) = tokio::sync::mpsc::channel(8);
    scheduler.receiver = input_rx;
    scheduler.config.max_inflight_backlog = 1;
    let awaiting = TxnId::new(3, 0);
    scheduler.process_scheduler_input(SchedulerInput::Txn(Box::new(one_part_header(3))));
    assert!(scheduler.parts.is_awaiting(awaiting));
    assert_eq!(
        scheduler.intake_closure(),
        Some(IntakeClosure::BacklogFull),
        "a txn waiting for parts counts against the bound"
    );

    let later = make_local_write_txn(4, 0);
    input_tx
        .try_send(SchedulerInput::Txn(Box::new(later)))
        .expect("room on the channel");
    let mut builder = nodedb_cluster::calvin::types::PartTasksBuilder::new();
    builder
        .push(
            &plan_wire::encode(&truncate_plan()).expect("encode"),
            &[test_coll_vshard()],
        )
        .expect("push");
    let plans = builder.take().expect("encode");
    input_tx
        .try_send(SchedulerInput::TxnPart {
            txn: TxnIdWire {
                epoch: 3,
                position: 0,
            },
            index: 0,
            first_task: 0,
            plans: Arc::new(plans),
            chunk: None,
        })
        .expect("room on the channel");

    assert!(!scheduler.pass_intake_lane(), "the gate stays closed");
    assert!(
        !scheduler.parts.is_awaiting(awaiting),
        "the part got through the lane"
    );
    assert!(scheduler.pending.contains_key(&awaiting), "it staged");
    assert_eq!(scheduler.parts.lane.held_len(), 1, "the new txn is held");
    assert!(!scheduler.pending.contains_key(&TxnId::new(4, 0)));
}
