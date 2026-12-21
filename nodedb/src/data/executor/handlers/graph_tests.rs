use std::time::{Duration, Instant};

use nodedb_bridge::buffer::{Consumer, Producer, RingBuffer};
use nodedb_physical::physical_plan::{GraphOp, PhysicalPlan};
use nodedb_types::Surrogate;

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::bridge::envelope::{Admission, ExemptReason, Priority, Request, Status};
use crate::control::server::payload_merge::extract_msgpack_elements;
use crate::types::{DatabaseId, Lsn, ReadConsistency, RequestId, TraceId, VShardId};

/// A core and the bridge ends it needs to stay open.
struct Harness {
    core: CoreLoop,
    _requests: Producer<BridgeRequest>,
    _responses: Consumer<BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn harness() -> Harness {
    let dir = tempfile::tempdir().expect("tempdir");
    let (requests, request_rx) = RingBuffer::channel::<BridgeRequest>(8);
    let (response_tx, responses) = RingBuffer::channel::<BridgeResponse>(8);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            request_rx,
            response_tx,
            dir.path(),
            std::sync::Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    Harness {
        core,
        _requests: requests,
        _responses: responses,
        _dir: dir,
    }
}

fn task(lsn: u64) -> ExecutionTask {
    ExecutionTask::new(Request {
        request_id: RequestId::new(1),
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        vshard_id: VShardId::new(0),
        stream: crate::bridge::envelope::RequestStream::Internal,
        plan: PhysicalPlan::Graph(GraphOp::Neighbors {
            node_id: "a".to_string(),
            edge_labels: Vec::new(),
            direction: Direction::Out,
            rls_filters: Vec::new(),
            collection: None,
            scope: GraphReadScope::default(),
        }),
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

/// A core holding the edges `a -KNOWS-> b` and `a -KNOWS-> c`, each with
/// the property map `{"w": 1}`.
fn two_edges() -> Harness {
    let mut h = harness();
    let properties = nodedb_graph::encode_edge_properties(std::collections::HashMap::from([(
        "w".to_string(),
        nodedb_types::Value::Integer(1),
    )]))
    .expect("encode properties");
    for (lsn, dst, surrogate) in [(10, "b", 2), (11, "c", 3)] {
        let put = h.core.execute_edge_put(
            &task(lsn),
            EdgePutParams {
                tid: 1,
                collection: "knows",
                src_id: "a",
                label: "KNOWS",
                dst_id: dst,
                edge_id: "",
                properties: &properties,
                src_surrogate: Surrogate::new(1),
                dst_surrogate: Surrogate::new(surrogate),
                valid_from_ms: None,
                valid_until_ms: None,
            },
        );
        assert_eq!(put.status, Status::Ok, "{:?}", put.error_code);
    }
    h
}

/// One `NeighborsMulti` hop from `a`. A named collection returns each
/// edge's properties, which takes the oriented row path. No collection
/// takes the durable CSR path.
fn hop(h: &Harness, collection: Option<&str>, max_results: u32) -> Response {
    let nodes = vec!["a".to_string()];
    h.core.execute_graph_neighbors_multi(
        &task(20),
        1,
        GraphNeighborsMultiArgs {
            node_ids: &nodes,
            edge_labels: &[],
            direction: Direction::Out,
            max_results,
            collection,
            edge_predicate: &[],
            with_properties: collection.is_some(),
            with_weights: false,
            scope: &GraphReadScope::default(),
        },
    )
}

/// A cross-shard edge sits on both endpoints' cores. Each node's edges
/// come from its home core only, so a read gathered from every core
/// returns each edge once.
#[test]
fn a_core_answers_neighbors_only_for_the_nodes_it_homes() {
    let mut h = harness();
    h.core.set_num_cores(2);
    let on_core = |parity: usize| {
        (0..)
            .map(|i| format!("n{i}"))
            .find(|n| VShardId::from_key(n.as_bytes()).as_u32() as usize % 2 == parity)
            .unwrap_or_default()
    };
    let (home, peer) = (on_core(0), on_core(1));
    let put = h.core.execute_edge_put(
        &task(10),
        EdgePutParams {
            tid: 1,
            collection: "knows",
            src_id: &home,
            label: "KNOWS",
            dst_id: &peer,
            edge_id: "",
            properties: &[],
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert_eq!(put.status, Status::Ok, "{:?}", put.error_code);
    let rows = |node: &str, direction| {
        let resp = h.core.execute_graph_neighbors(
            &task(20),
            1,
            GraphNeighborsArgs {
                node_id: node,
                edge_labels: &[],
                direction,
                collection: Some("knows"),
                scope: &GraphReadScope::default(),
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        extract_msgpack_elements(resp.payload.as_ref())
            .expect("rows")
            .len()
    };
    assert_eq!(rows(&home, Direction::Out), 1, "the home core answers");
    assert_eq!(rows(&peer, Direction::In), 0, "the peer's home answers");
}

/// A hop within its cap answers every row in one terminal frame.
#[test]
fn a_hop_within_its_cap_answers_one_terminal_frame() {
    let h = two_edges();
    for collection in [None, Some("knows")] {
        let resp = hop(&h, collection, 10);
        assert!(!resp.partial, "a hop answer is a terminal frame");
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
        let rows = extract_msgpack_elements(resp.payload.as_ref()).expect("rows");
        assert_eq!(rows.len(), 2, "both edges of `a`");
    }
}

/// A hop that outgrows its cap is refused in one terminal frame. A
/// lone `Partial` frame leaves the gather waiting for a terminal one.
#[test]
fn a_hop_past_its_cap_is_refused_in_one_terminal_frame() {
    let h = two_edges();
    for collection in [None, Some("knows")] {
        let resp = hop(&h, collection, 1);
        assert!(!resp.partial, "a cut hop still ends in a terminal frame");
        assert_eq!(resp.status, Status::Error);
        assert!(resp.payload.is_empty());
    }
}
