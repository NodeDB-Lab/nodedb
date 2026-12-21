use std::sync::Arc;

use nodedb_bridge::buffer::RingBuffer;

use super::*;
use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
use crate::engine::graph::edge_store::temporal::{EdgeValuePayload, versioned_edge_key};
use crate::types::VShardId;

fn open_core(dir: &std::path::Path) -> CoreLoop {
    let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core loop")
}

/// Two node keys whose key vShards differ.
fn two_homes() -> (String, String) {
    let a = "n0".to_string();
    let home = VShardId::from_key(a.as_bytes());
    let b = (1..4096)
        .map(|i| format!("n{i}"))
        .find(|k| VShardId::from_key(k.as_bytes()) != home)
        .expect("a second home in 4096 keys");
    (a, b)
}

fn edge_keys(core: &CoreLoop) -> Vec<String> {
    let mut keys: Vec<String> = core
        .edge_store
        .export_edges()
        .expect("export")
        .into_iter()
        .map(|(_, _, key, _)| key)
        .collect();
    keys.sort();
    keys
}

/// The purge takes the edges only departed vShards hold, keeps an edge a
/// resident vShard holds, and a second run finds nothing left.
#[test]
fn a_departure_purge_keeps_what_a_resident_vshard_holds() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut core = open_core(dir.path());
    let (a, b) = two_homes();
    let value = EdgeValuePayload::new(0, i64::MAX, Vec::new())
        .encode()
        .expect("payload");
    let tid = TenantId::new(1);
    for (src, dst) in [(&a, &a), (&a, &b), (&b, &b)] {
        let key = versioned_edge_key("g", src, "L", dst, 1).expect("key");
        core.edge_store
            .put_edge_raw(0, tid, &key, &value)
            .expect("put");
    }
    let departed = [VShardId::from_key(a.as_bytes()).as_u32()];
    let resident = [VShardId::from_key(b.as_bytes()).as_u32()];

    let purged = core
        .purge_departed_vshards(&departed, &resident, &[])
        .expect("purge");
    assert_eq!(purged.edge_versions, 1);
    let mut kept = vec![
        versioned_edge_key("g", &a, "L", &b, 1).expect("key"),
        versioned_edge_key("g", &b, "L", &b, 1).expect("key"),
    ];
    kept.sort();
    assert_eq!(edge_keys(&core), kept);

    let again = core
        .purge_departed_vshards(&departed, &resident, &[])
        .expect("a second purge");
    assert_eq!(again, DeparturePurged::default(), "the purge is idempotent");
}
