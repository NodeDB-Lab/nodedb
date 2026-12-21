use super::*;
use crate::bridge::envelope::{Admission, ExemptReason, PhysicalPlan, Priority, Request, Status};
use crate::event::WriteOp;
use crate::event::bus::create_event_bus_with_capacity;
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TenantId, TraceId, VShardId};
use nodedb_bridge::buffer::RingBuffer;
use nodedb_physical::physical_plan::GraphOp;
use std::time::{Duration, Instant};

const TID: u64 = 1;

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

fn make_task_with_lsn(op: GraphOp, lsn: u64) -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(TID),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Graph(op),
        deadline: Instant::now() + Duration::from_secs(5),
        priority: Priority::Normal,
        trace_id: TraceId::ZERO,
        consistency: ReadConsistency::Strong,
        idempotency_key: None,
        event_source: crate::event::EventSource::User,
        user_roles: Vec::new(),
        user_id: None,
        statement_digest: None,
        txn_id: None,
        wal_lsn: Some(Lsn::new(lsn)),
        resolved_now_ms: None,
        commit_hlc: None,
        system_ordinal: None,
        config_pins: None,
        admission: Admission::Exempt(ExemptReason::Read),
    })
}

fn db() -> u64 {
    DatabaseId::DEFAULT.as_u64()
}

fn set_labels(node: &str, labels: &[&str]) -> GraphOp {
    GraphOp::SetNodeLabels {
        node_id: node.to_string(),
        labels: labels.iter().map(|l| l.to_string()).collect(),
    }
}

/// Intern `count` distinct labels `L0..` on the node `filler`.
fn fill_labels(core: &mut CoreLoop, count: usize) {
    let partition = core.csr_partition_mut(db(), TID);
    for i in 0..count {
        let added = partition
            .add_node_label("filler", &format!("L{i}"))
            .expect("label filler");
        assert!(added, "label L{i} fits under the limit");
    }
}

/// The labels `node` carries, sorted.
fn labels_of(core: &CoreLoop, node: &str) -> Vec<String> {
    let partition = core.csr_partition(db(), TID).expect("partition");
    let id = partition.node_id_raw(node).expect("node exists");
    let mut labels: Vec<String> = partition
        .node_labels(id)
        .into_iter()
        .map(str::to_string)
        .collect();
    labels.sort();
    labels
}

fn affected(resp: &Response) -> u64 {
    crate::control::server::shared::sql::staging_predicates::require_affected_count(
        resp.payload.as_bytes(),
    )
    .expect("a node-label op reports an affected count")
}

#[test]
fn set_node_labels_emits_cdc_on_nameable_label_stream() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
    let mut h = make_core();
    h.core
        .set_event_producer(producers.pop().expect("producer"));

    let op = set_labels("alice", &["Person"]);
    let task = make_task_with_lsn(op.clone(), 88);
    let resp = h.core.dispatch_graph(&task, &op);
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(affected(&resp), 1, "a set touches exactly one node");

    let event = consumers[0]
        .try_recv()
        .expect("SetNodeLabels must emit a CDC WriteEvent");
    assert_eq!(
        event.collection.as_ref(),
        crate::event::graph_cdc::GRAPH_LABEL_STREAM,
        "node-label CDC uses the nameable stream, not the NUL sentinel"
    );
    assert_eq!(event.row_id.as_str(), "alice");
    assert_eq!(event.op, WriteOp::Insert);
    assert_eq!(event.lsn, Lsn::new(88));
}

#[test]
fn remove_node_labels_emits_cdc_delete() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
    let mut h = make_core();
    h.core
        .set_event_producer(producers.pop().expect("producer"));

    let op = GraphOp::RemoveNodeLabels {
        node_id: "alice".to_string(),
        labels: vec!["Person".to_string()],
    };
    let task = make_task_with_lsn(op.clone(), 89);
    let resp = h.core.dispatch_graph(&task, &op);
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        affected(&resp),
        0,
        "'alice' was never labeled, so there is no node to remove from"
    );

    let event = consumers[0]
        .try_recv()
        .expect("RemoveNodeLabels must emit a CDC WriteEvent");
    assert_eq!(
        event.collection.as_ref(),
        crate::event::graph_cdc::GRAPH_LABEL_STREAM
    );
    assert_eq!(event.row_id.as_str(), "alice");
    assert_eq!(event.op, WriteOp::Delete);
    assert!(event.old_value.is_some(), "removed labels ride old_value");
}

#[test]
fn label_past_the_limit_refuses_the_set_and_applies_nothing() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
    let mut h = make_core();
    h.core
        .set_event_producer(producers.pop().expect("producer"));
    // One bit stays free after `L0..L61` and the node's own `Seed`.
    fill_labels(&mut h.core, NODE_LABEL_LIMIT - 2);
    h.core
        .csr_partition_mut(db(), TID)
        .add_node_label("alice", "Seed")
        .expect("label alice");

    // `L1` is interned, `Fresh` takes the last bit, `Over` has none.
    let op = set_labels("alice", &["L1", "Fresh", "Over"]);
    let task = make_task_with_lsn(op.clone(), 90);
    let resp = h.core.dispatch_graph(&task, &op);

    assert_eq!(resp.status, Status::Error);
    assert_eq!(
        resp.error_code.as_deref(),
        Some(&ErrorCode::NodeLabelLimit {
            node: "alice".into(),
            label: "Over".into(),
            limit: NODE_LABEL_LIMIT,
        })
    );
    assert_eq!(labels_of(&h.core, "alice"), vec!["Seed".to_string()]);
    let partition = h.core.csr_partition(db(), TID).expect("partition");
    assert!(
        !partition.has_node_label_name("Fresh"),
        "the bit the refused set took is free again"
    );
    assert!(
        consumers[0].try_recv().is_none(),
        "a refused set emits no CDC"
    );

    // The freed bit takes a label again.
    let op = set_labels("alice", &["Fresh"]);
    let resp = h
        .core
        .dispatch_graph(&make_task_with_lsn(op.clone(), 91), &op);
    assert_eq!(resp.status, Status::Ok);
}

#[test]
fn label_past_the_limit_on_a_new_node_leaves_no_node() {
    let mut h = make_core();
    fill_labels(&mut h.core, NODE_LABEL_LIMIT - 1);

    let op = set_labels("bob", &["Fresh", "Over"]);
    let resp = h
        .core
        .dispatch_graph(&make_task_with_lsn(op.clone(), 92), &op);

    assert_eq!(resp.status, Status::Error);
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::NodeLabelLimit { label, .. }) if label == "Over"
    ));
    let partition = h.core.csr_partition(db(), TID).expect("partition");
    assert!(
        !partition.contains_node("bob"),
        "the refused set interned no node"
    );
    assert!(!partition.has_node_label_name("Fresh"));
}

#[test]
fn repeated_label_is_a_noop_success() {
    let mut h = make_core();
    let op = set_labels("alice", &["Person"]);
    let resp = h
        .core
        .dispatch_graph(&make_task_with_lsn(op.clone(), 93), &op);
    assert_eq!(resp.status, Status::Ok);

    let op = set_labels("alice", &["Person", "Person"]);
    let resp = h
        .core
        .dispatch_graph(&make_task_with_lsn(op.clone(), 94), &op);
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(affected(&resp), 1);
    assert_eq!(labels_of(&h.core, "alice"), vec!["Person".to_string()]);
}

#[test]
fn repeated_label_at_the_limit_is_a_noop_success() {
    let mut h = make_core();
    fill_labels(&mut h.core, NODE_LABEL_LIMIT);

    let op = set_labels("filler", &["L0", "L63", "L0"]);
    let resp = h
        .core
        .dispatch_graph(&make_task_with_lsn(op.clone(), 95), &op);
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(labels_of(&h.core, "filler").len(), NODE_LABEL_LIMIT);
}
