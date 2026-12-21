use std::sync::Arc;

use nodedb_array::sync::replica_id::ReplicaId;
use nodedb_array::sync::snapshot::CoordRange;
use nodedb_types::sync::wire::array::ArrayRejectClass;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::array_sync::OriginApplyEngine;
use crate::control::security::identity::{AuthMethod, AuthenticatedIdentity, Role};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use crate::wal::WalManager;

const ARRAY: &str = "poisoned-snapshot-array";

fn writer(dir: &std::path::Path) -> OriginArrayInbound {
    let wal = Arc::new(WalManager::open_for_testing(&dir.join("snap.wal")).expect("wal"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let shared = SharedState::new(dispatcher, wal).expect("shared state");
    let identity = AuthenticatedIdentity::new_regular(
        1,
        "snapshot-writer",
        TenantId::new(7),
        AuthMethod::Trust,
        vec![Role::ReadWrite],
        Some(DatabaseId::DEFAULT),
        AuthenticatedIdentity::default_database_set(false),
    );
    let engine = Arc::new(OriginApplyEngine::new(
        Arc::clone(&shared.array_sync_schemas),
        Arc::clone(&shared.array_sync_op_log),
    ));
    OriginArrayInbound::new(
        engine,
        Arc::clone(&shared.array_sync_schemas),
        shared,
        identity,
    )
}

fn header(ms: u64) -> ArraySnapshotMsg {
    let header = SnapshotHeader {
        array: ARRAY.into(),
        coord_range: CoordRange {
            lo: Vec::new(),
            hi: Vec::new(),
        },
        total_chunks: 2,
        snapshot_hlc: Hlc::new(ms, 0, ReplicaId(3)).expect("hlc"),
        schema_hlc: Hlc::ZERO,
    };
    ArraySnapshotMsg {
        array: ARRAY.into(),
        header_payload: zerompk::to_msgpack_vec(&header).expect("encode header"),
    }
}

#[test]
fn a_poisoned_lock_discards_every_buffer_and_draws_a_transient_reject() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let inbound = writer(dir.path());
    assert!(matches!(
        inbound.handle_snapshot_header(&header(1)),
        Ok(InboundOutcome::SnapshotPartial { .. })
    ));

    std::thread::scope(|scope| {
        let panicked = scope
            .spawn(|| {
                let _guard = inbound.snapshots().lock().expect("unpoisoned lock");
                panic!("poison the snapshot lock");
            })
            .join();
        assert!(panicked.is_err());
    });
    assert!(inbound.snapshots().is_poisoned());

    let reject = inbound
        .handle_snapshot_header(&header(2))
        .expect_err("a poisoned lock must draw a reject, never silence");
    assert_eq!(reject.reason, ArrayRejectReason::SnapshotBufferLost);
    assert_eq!(reject.class(), ArrayRejectClass::Transient);
    assert_eq!(reject.array, ARRAY);

    assert!(!inbound.snapshots().is_poisoned(), "the poison is cleared");
    assert!(
        inbound.snapshots().lock().expect("lock").is_empty(),
        "every untrusted buffer is discarded"
    );
    assert!(matches!(
        inbound.handle_snapshot_header(&header(2)),
        Ok(InboundOutcome::SnapshotPartial { .. })
    ));
}

#[test]
fn snapshot_header_with_out_of_range_hlc_draws_shape_invalid() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let inbound = writer(dir.path());
    let invalid = Hlc {
        physical_ms: nodedb_array::sync::hlc::MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: ReplicaId(3),
    };
    for (snapshot_hlc, schema_hlc) in [
        (invalid, Hlc::ZERO),
        (Hlc::new(1, 0, ReplicaId(3)).expect("hlc"), invalid),
    ] {
        let hdr = SnapshotHeader {
            array: ARRAY.into(),
            coord_range: CoordRange {
                lo: Vec::new(),
                hi: Vec::new(),
            },
            total_chunks: 1,
            snapshot_hlc,
            schema_hlc,
        };
        let msg = ArraySnapshotMsg {
            array: ARRAY.into(),
            header_payload: zerompk::to_msgpack_vec(&hdr).expect("encode header"),
        };
        let reject = inbound
            .handle_snapshot_header(&msg)
            .expect_err("invalid HLC in header must reject");
        assert_eq!(reject.reason, ArrayRejectReason::ShapeInvalid);
    }
}

#[tokio::test]
async fn snapshot_chunk_with_out_of_range_hlc_draws_shape_invalid() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let inbound = writer(dir.path());
    let invalid = Hlc {
        physical_ms: nodedb_array::sync::hlc::MAX_PHYSICAL_MS + 1,
        logical: 0,
        replica_id: ReplicaId(3),
    };
    let msg = ArraySnapshotChunkMsg {
        array: ARRAY.into(),
        snapshot_hlc_bytes: invalid.to_bytes(),
        chunk_index: 0,
        total_chunks: 1,
        payload: vec![1, 2, 3],
    };
    let reject = inbound
        .handle_snapshot_chunk(&msg)
        .await
        .expect_err("invalid HLC in chunk must reject");
    assert_eq!(reject.reason, ArrayRejectReason::ShapeInvalid);
}
