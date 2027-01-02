use std::sync::Arc;

use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
use crate::data::executor::task::TaskState;
use crate::event::EventSource;
use crate::event::graph_cdc::{GRAPH_LABEL_STREAM, edge_row_id};
use crate::types::{ReadConsistency, RequestId, TraceId, VShardId};

fn make_core() -> (CoreLoop, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let (_request_tx, request_rx) = RingBuffer::channel::<BridgeRequest>(8);
    let (response_tx, _response_rx) = RingBuffer::channel::<BridgeResponse>(8);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            request_rx,
            response_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open CoreLoop");
    (core, dir)
}

fn stage_task(plan: &PhysicalPlan, source: EventSource, txn_id: TxnId) -> ExecutionTask {
    ExecutionTask {
        request: Request {
            request_id: RequestId::new(1),
            tenant_id: TenantId::new(1),
            database_id: DatabaseId::DEFAULT,
            vshard_id: VShardId::new(0),
            stream: crate::bridge::envelope::RequestStream::Internal,
            plan: plan.clone(),
            deadline: std::time::Instant::now() + std::time::Duration::from_secs(1),
            priority: Priority::Normal,
            trace_id: TraceId::ZERO,
            consistency: ReadConsistency::Strong,
            idempotency_key: None,
            event_source: source,
            user_roles: Vec::new(),
            user_id: None,
            statement_digest: None,
            txn_id: Some(txn_id),
            wal_lsn: None,
            resolved_now_ms: None,
            commit_hlc: None,
            system_ordinal: None,
            config_pins: None,
            admission: Admission::Exempt(ExemptReason::AlreadyOrdered),
        },
        state: TaskState::Running,
        wal_lsn: None,
        resolved_now_ms: None,
        cancel_flag: None,
    }
}

fn stage(core: &mut CoreLoop, plan: PhysicalPlan, source: EventSource, txn_id: TxnId) {
    let task = stage_task(&plan, source, txn_id);
    let response = core.execute_stage_write(&task, 1, &plan);
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
}

fn edge_put(dst: &str) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: dst.into(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    })
}

fn body_rows(core: &CoreLoop, txn_id: TxnId) -> Vec<(String, String)> {
    let mut rows = core
        .txn_overlays
        .get(&txn_id)
        .map(|overlay| {
            overlay
                .body_writes(DatabaseId::DEFAULT, TenantId::new(1))
                .rows
        })
        .unwrap_or_default();
    rows.sort();
    rows
}

/// A trigger body's edge commits as a `Trigger` row beside the client's
/// edge in the same collection, and a body delete of the client's edge
/// keeps it the client's.
#[test]
fn a_body_edge_is_tagged_beside_the_clients_edge() {
    let (mut core, _dir) = make_core();
    let txn = TxnId::new(7);
    stage(&mut core, edge_put("b"), EventSource::User, txn);
    stage(&mut core, edge_put("c"), EventSource::Trigger, txn);
    stage(
        &mut core,
        PhysicalPlan::Graph(GraphOp::EdgeDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
            src_id: "a".into(),
            label: "KNOWS".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
        }),
        EventSource::Trigger,
        txn,
    );
    assert_eq!(
        body_rows(&core, txn),
        vec![("social".to_string(), edge_row_id("a", "KNOWS", "c"))]
    );
}

/// A trigger body's node-label delta commits as a `Trigger` row on the
/// label stream beside the client's delta.
#[test]
fn a_body_node_label_is_tagged_beside_the_clients_label() {
    let (mut core, _dir) = make_core();
    let txn = TxnId::new(8);
    let set = |node: &str| {
        PhysicalPlan::Graph(GraphOp::SetNodeLabels {
            node_id: node.into(),
            labels: vec!["Person".into()],
        })
    };
    stage(&mut core, set("n1"), EventSource::User, txn);
    stage(&mut core, set("n2"), EventSource::Trigger, txn);
    assert_eq!(
        body_rows(&core, txn),
        vec![(GRAPH_LABEL_STREAM.to_string(), "n2".to_string())]
    );
}

/// A staged label set past the partition's distinct-label limit is
/// refused at stage, counting the labels the transaction staged before.
/// A set of interned labels still stages.
#[test]
fn a_staged_label_set_past_the_limit_is_refused() {
    use crate::data::executor::dispatch::graph::node_labels::NODE_LABEL_LIMIT;

    let (mut core, _dir) = make_core();
    let partition = core.csr_partition_mut(DatabaseId::DEFAULT.as_u64(), 1);
    for i in 0..NODE_LABEL_LIMIT - 1 {
        partition
            .add_node_label("filler", &format!("L{i}"))
            .expect("label filler");
    }
    let txn = TxnId::new(9);
    let set = |node: &str, label: &str| {
        PhysicalPlan::Graph(GraphOp::SetNodeLabels {
            node_id: node.into(),
            labels: vec![label.into()],
        })
    };
    stage(&mut core, set("n1", "Fresh"), EventSource::User, txn);
    stage(&mut core, set("n2", "L0"), EventSource::User, txn);
    let over = set("n3", "Over");
    let response = core.execute_stage_write(&stage_task(&over, EventSource::User, txn), 1, &over);
    assert_eq!(response.status, Status::Error);
    assert_eq!(
        response.error_code.as_deref(),
        Some(&ErrorCode::NodeLabelLimit {
            node: "n3".into(),
            label: "Over".into(),
            limit: NODE_LABEL_LIMIT,
        })
    );
}

fn owner_predicate(owner: &str) -> nodedb_types::RlsWriteCheck {
    let filter = crate::bridge::scan_filter::ScanFilter {
        field: "owner".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    nodedb_types::RlsWriteCheck::from_injected(
        zerompk::to_msgpack_vec(&vec![filter]).expect("encode filter"),
    )
}

fn owner_edge_props(owner: &str) -> Vec<u8> {
    nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({ "owner": owner }))
        .expect("encode edge props")
}

fn edge_delete_plan(dst: &str, rls_write_check: nodedb_types::RlsWriteCheck) -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::EdgeDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: dst.into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        rls_write_check,
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    })
}

#[test]
fn staged_edge_delete_enforces_rls_against_durable_and_staged_pre_images() {
    use crate::engine::graph::edge_store::EdgeRef;

    let (mut core, _dir) = make_core();
    core.edge_store
        .put_edge_versioned(
            EdgeRef::new(
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "social",
                "a",
                "KNOWS",
                "bob_durable",
            ),
            &owner_edge_props("bob"),
            1,
            0,
            i64::MAX,
        )
        .expect("seed bob edge");
    core.edge_store
        .put_edge_versioned(
            EdgeRef::new(
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "social",
                "a",
                "KNOWS",
                "alice_durable",
            ),
            &owner_edge_props("alice"),
            2,
            0,
            i64::MAX,
        )
        .expect("seed alice edge");

    let txn = TxnId::new(12);
    let check = owner_predicate("alice");
    let denied = edge_delete_plan("bob_durable", check.clone());
    let resp = core.execute_stage_write(&stage_task(&denied, EventSource::User, txn), 1, &denied);
    assert_eq!(resp.status, Status::Error);
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));
    assert!(
        core.graph_txn_overlays.get(&txn).is_none_or(|o| o
            .staged_edge_presence_with_id(
                &graph_coll_key(&stage_task(&denied, EventSource::User, txn), 1, "social"),
                "a",
                "KNOWS",
                "bob_durable",
                "",
            )
            .expect("presence")
            .is_none()),
        "denied delete must not stage a tombstone"
    );

    let uninjected = edge_delete_plan(
        "alice_durable",
        nodedb_types::RlsWriteCheck::pending_injection(),
    );
    let resp_uninjected = core.execute_stage_write(
        &stage_task(&uninjected, EventSource::User, txn),
        1,
        &uninjected,
    );
    assert_eq!(resp_uninjected.status, Status::Error);

    let allowed = edge_delete_plan("alice_durable", check.clone());
    stage(&mut core, allowed, EventSource::User, txn);

    // Same-txn staged put with unauthorized properties is denied, authorized succeeds.
    let put_bob = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: "staged_bob".into(),
        edge_id: String::new(),
        properties: owner_edge_props("bob"),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(3),
        valid_from_ms: None,
        valid_until_ms: None,
    });
    stage(&mut core, put_bob, EventSource::User, txn);
    let del_staged_bob = edge_delete_plan("staged_bob", check.clone());
    let resp_staged = core.execute_stage_write(
        &stage_task(&del_staged_bob, EventSource::User, txn),
        1,
        &del_staged_bob,
    );
    assert_eq!(resp_staged.status, Status::Error);
    assert!(matches!(
        resp_staged.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));

    let put_alice = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: "staged_alice".into(),
        edge_id: String::new(),
        properties: owner_edge_props("alice"),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(4),
        valid_from_ms: None,
        valid_until_ms: None,
    });
    stage(&mut core, put_alice, EventSource::User, txn);
    stage(
        &mut core,
        edge_delete_plan("staged_alice", check),
        EventSource::User,
        txn,
    );
}

fn seed_owned_edge(core: &mut CoreLoop, dst: &str, owner: &str, system_from: i64) {
    core.edge_store
        .put_edge_versioned(
            crate::engine::graph::edge_store::EdgeRef::new(
                DatabaseId::DEFAULT,
                TenantId::new(1),
                "social",
                "a",
                "KNOWS",
                dst,
            ),
            &owner_edge_props(owner),
            system_from,
            0,
            i64::MAX,
        )
        .expect("seed edge");
}

fn pinned_delete(dst: &str, owner: &str) -> BatchEdge {
    BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "social"),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: dst.into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: EdgePrecondition::Holds(owner_edge_props(owner)),
    }
}

/// The single and the batch form of a decided delete of `a -> b`.
fn pinned_deletes(owner: &str) -> [PhysicalPlan; 2] {
    let edge = pinned_delete("b", owner);
    [
        PhysicalPlan::Graph(GraphOp::EdgeDelete {
            collection: edge.collection.clone(),
            src_id: edge.src_id.clone(),
            label: edge.label.clone(),
            dst_id: edge.dst_id.clone(),
            edge_id: edge.edge_id.clone(),
            src_surrogate: edge.src_surrogate,
            dst_surrogate: edge.dst_surrogate,
            rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
            precondition: edge.precondition.clone(),
        }),
        PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch { edges: vec![edge] }),
    ]
}

/// Both homes of an edge stage the same delete under their own vShard. An
/// edge that changed since the decision refuses on each of them, so every
/// participant votes abort. An unchanged edge stages on each of them.
#[test]
fn both_homes_give_a_pinned_delete_the_same_answer() {
    let homes = [
        VShardId::from_key("a".as_bytes()),
        VShardId::from_key("b".as_bytes()),
    ];
    assert_ne!(homes[0], homes[1], "the edge has two homes");
    let mut next_txn = 20;
    for (stored, stages) in [("bob", false), ("alice", true)] {
        for home in homes {
            // Each home holds the edge in its own store.
            let (mut core, _dir) = make_core();
            seed_owned_edge(&mut core, "b", "alice", 1);
            seed_owned_edge(&mut core, "b", stored, 2);
            for plan in pinned_deletes("alice") {
                next_txn += 1;
                let mut task = stage_task(&plan, EventSource::User, TxnId::new(next_txn));
                task.request.vshard_id = home;
                let response = core.execute_stage_write(&task, 1, &plan);
                if stages {
                    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
                } else {
                    assert_eq!(
                        response.error_code.as_deref(),
                        Some(&ErrorCode::OllpRetryRequired)
                    );
                }
            }
        }
    }
}

/// An edge a batch names twice is checked against the stored edge both
/// times, never against the batch's own staged delete.
#[test]
fn a_pinned_edge_named_twice_stages() {
    let (mut core, _dir) = make_core();
    seed_owned_edge(&mut core, "b", "alice", 1);
    let batch = PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch {
        edges: vec![pinned_delete("b", "alice"), pinned_delete("b", "alice")],
    });
    stage(&mut core, batch, EventSource::User, TxnId::new(40));
}
