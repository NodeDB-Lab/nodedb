use std::sync::Arc;

use crate::data::executor::core_loop::CoreLoop;
use crate::engine::vector::distance::DistanceMetric;

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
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

fn restore(core: &mut CoreLoop, payload: &[u8]) -> usize {
    let tombstones = nodedb_wal::TombstoneSet::new();
    let mut skipped = 0;
    core.restore_vector_params_record(0, 7, 5, payload, &tombstones.for_database(0), &mut skipped);
    skipped
}

fn payload(metric: &str) -> Vec<u8> {
    zerompk::to_msgpack_vec(&(
        "emb".to_string(),
        16usize,
        200usize,
        metric.to_string(),
        "hnsw".to_string(),
        8usize,
        256usize,
        16usize,
        "body".to_string(),
        3usize,
    ))
    .expect("encode")
}

/// The shape the WAL writer encodes restores the configuration and the
/// declared dimension.
#[test]
fn the_written_shape_restores_params() {
    let mut h = make_core();
    assert_eq!(restore(&mut h.core, &payload("l2")), 0);
    let key = CoreLoop::vector_index_key(0, 7, "emb", "body");
    let params = h.core.vector_params.get(&key).expect("params restored");
    assert_eq!(params.metric, DistanceMetric::L2);
    assert_eq!(params.m, 16);
    assert_eq!(h.core.declared_dims.get(&key), Some(&3));
    assert!(!h.core.replay_halted());
}

/// A four-element tuple is not the written shape. Replay halts on it
/// instead of restoring a partial configuration.
#[test]
fn a_short_tuple_halts_replay() {
    let mut h = make_core();
    let short =
        zerompk::to_msgpack_vec(&("emb".to_string(), 16usize, 200usize, "l2")).expect("encode");
    assert_eq!(restore(&mut h.core, &short), 1);
    assert!(h.core.vector_params.is_empty());
    assert!(h.core.replay_halted());
}

/// An unknown metric halts replay instead of building a cosine index.
#[test]
fn an_unknown_metric_halts_replay() {
    let mut h = make_core();
    assert_eq!(restore(&mut h.core, &payload("bogus")), 1);
    assert!(h.core.vector_params.is_empty());
    assert!(h.core.replay_halted());
}
