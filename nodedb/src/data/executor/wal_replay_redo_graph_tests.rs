use super::*;
use crate::wal::{RedoRecord, RedoSubRecord};
use nodedb_wal::record::WalRecordArgs;
use std::sync::Arc;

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

fn edge_put_sub(collection: &str, src: &str, label: &str, dst: &str) -> RedoSubRecord {
    let payload = zerompk::to_msgpack_vec(&crate::wal::EdgePutRedo {
        collection: collection.to_string(),
        src_id: src.to_string(),
        label: label.to_string(),
        dst_id: dst.to_string(),
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: 10,
        dst_surrogate: 20,
        system_from: Some(nodedb_types::ms_to_ordinal_upper(100)),
        applied: None,
        valid_from_ms: None,
        valid_until_ms: None,
    })
    .expect("encode edge put sub-record");
    RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload,
    }
}

fn redo_record(tenant_id: u64, ops: Vec<RedoSubRecord>) -> WalRecord {
    let redo = RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn: 1,
        tenant_id,
        vshard_id: crate::types::VShardId::from_key(b"a").as_u32(),
        database_id: 0,
        payload: redo.to_bytes().expect("encode redo record"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

fn edge_count(h: &CoreHarness, collection: &str, src: &str) -> usize {
    h.core
        .edge_store
        .neighbors_out(0, crate::types::TenantId::new(7), collection, src, None)
        .expect("neighbors_out")
        .len()
}

#[test]
fn redo_graph_edge_put_restores_edge() {
    let mut h = make_core();
    let record = redo_record(7, vec![edge_put_sub("knows", "a", "KNOWS", "b")]);

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    assert_eq!(
        edge_count(&h, "knows", "a"),
        1,
        "graph edge must be restored from redo replay"
    );
    let stats = h
        .core
        .edge_store
        .collection_stats(0, crate::types::TenantId::new(7), "knows", None)
        .expect("graph stats after redo");
    assert_eq!(stats.edge_count, 1, "source-home redo must restore stats");
    let historical = h
        .core
        .edge_store
        .collection_stats(
            0,
            crate::types::TenantId::new(7),
            "knows",
            Some(nodedb_types::ms_to_ordinal_upper(100)),
        )
        .expect("historical graph stats after redo");
    assert_eq!(
        historical.edge_count, 1,
        "redo must restore the committed temporal version at its original time"
    );
}

#[test]
fn redo_graph_edge_put_notes_its_record_as_applied() {
    let mut h = make_core();
    let record = redo_record(7, vec![edge_put_sub("knows", "a", "KNOWS", "b")]);

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    assert_eq!(
        h.core.watermark,
        crate::types::Lsn::new(record.header.lsn),
        "graph edge redo replay must note its record as applied"
    );
}

#[test]
fn redo_graph_edge_put_idempotent_double_replay() {
    let mut h = make_core();
    let record = redo_record(7, vec![edge_put_sub("knows", "a", "KNOWS", "b")]);
    let tomb = nodedb_wal::TombstoneSet::new();

    // The edge is keyed by (src, label, dst); re-applying overwrites the
    // same versioned edge and CSR entry, so double replay converges to one.
    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &tomb)
        .expect("redo replay must succeed");
    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &tomb)
        .expect("redo replay must succeed");

    assert_eq!(
        edge_count(&h, "knows", "a"),
        1,
        "graph edge put must converge under double replay"
    );
}
