use super::*;
use std::sync::Arc;

use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::hnsw::HnswParams;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_types::{QualifiedCollection, Surrogate};

/// Holds the bridge endpoints + tempdir alive for the core's lifetime. The
/// tests drive the replay methods directly and never tick the event loop.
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

const TID: u64 = 1;

/// Append each plan through the **production autocommit WAL path**
/// (`wal_append_if_write`), then read the records back. Asserts every plan
/// produced a durable record (`Some(lsn)`) — the exact assertion that fails
/// on the pre-fix code, where these ops hit the catch-all `_ => None` and no
/// record was written.
fn append_via_autocommit(plans: &[PhysicalPlan]) -> Vec<nodedb_wal::WalRecord> {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    for plan in plans {
        let outcome = wal_append_if_write(
            &wal,
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            plan,
        )
        .expect("wal append");
        assert!(
            outcome.lsn.is_some(),
            "every one of these vector writes must produce a durable WAL record"
        );
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

fn direct_upsert_plan(surrogate: u32, vector: Vec<f32>) -> PhysicalPlan {
    PhysicalPlan::Vector(VectorOp::DirectUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vp"),
        field: "emb".into(),
        surrogate: Surrogate::new(surrogate),
        pk_bytes: Vec::new(),
        vector,
        payload: Vec::new(),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    })
}

fn du_index_key() -> (DatabaseId, TenantId, String) {
    CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), TID, "vp", "emb")
}

/// The vector-primary regression: an INSERT into a `primary='vector'`
/// collection (a `DirectUpsert`) must survive a WAL replay into a fresh
/// engine. Fails on the old path — no record was ever written.
#[test]
fn direct_upsert_survives_wal_replay() {
    let records = append_via_autocommit(&[direct_upsert_plan(42, vec![1.0, 2.0, 3.0])]);
    let mut h = make_core();
    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());
    let coll = h
        .core
        .vector_collections
        .get(&du_index_key())
        .expect("vector-primary collection rebuilt from WAL");
    assert_eq!(coll.len(), 1, "the upserted vector must be recovered");
    assert!(
        coll.local_for_surrogate(Surrogate::new(42)).is_some(),
        "the cross-engine surrogate must be rebound on recovery"
    );
}

/// A `DirectUpsert` record the restored checkpoint's stamp names is not
/// re-applied (no duplicate HNSW node); one it does not name replays.
#[test]
fn direct_upsert_stamp_gates_replay() {
    // Record LSNs are 1 (below/at) and 2 (above) after two appends.
    let records = append_via_autocommit(&[
        direct_upsert_plan(1, vec![1.0, 2.0, 3.0]),
        direct_upsert_plan(2, vec![4.0, 5.0, 6.0]),
    ]);
    assert_eq!(records.len(), 2);

    let mut h = make_core();
    // A restored checkpoint holding the first write, whose stamp names its
    // LSN. The second write is the WAL tail the checkpoint does not hold.
    let mut coll = VectorCollection::new(3, HnswParams::default());
    coll.insert_with_surrogate(vec![1.0, 2.0, 3.0], Surrogate::new(1))
        .unwrap();
    h.core.vector_collections.insert(du_index_key(), coll);
    h.core.floors.replay_floors.vector.set(
        crate::data::executor::applied_prefix::ReplayStamp::through(records[0].header.lsn),
    );

    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());

    let coll = h
        .core
        .vector_collections
        .get(&du_index_key())
        .expect("collection present");
    assert_eq!(
        coll.len(),
        2,
        "the record the stamp names is skipped and the other replays (no duplicate)"
    );
}

fn sparse_key(field: &str) -> (DatabaseId, TenantId, String, String) {
    let field = if field.is_empty() { "_sparse" } else { field };
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        "sc".into(),
        field.into(),
    )
}

#[test]
fn sparse_insert_survives_wal_replay() {
    let plan = PhysicalPlan::Vector(VectorOp::SparseInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sc"),
        field_name: "sv".into(),
        doc_id: "d1".into(),
        entries: vec![(10, 0.5), (20, 0.8)],
    });
    let records = append_via_autocommit(&[plan]);
    let mut h = make_core();
    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());
    let idx = h
        .core
        .sparse_vector_indexes
        .get(&sparse_key("sv"))
        .expect("sparse index rebuilt from WAL");
    assert_eq!(idx.doc_count(), 1, "the sparse document must be recovered");
}

/// A sparse insert the restored sparse-vector checkpoint's stamp names is
/// not replayed.
#[test]
fn a_sparse_insert_the_stamp_names_is_skipped() {
    let plan = PhysicalPlan::Vector(VectorOp::SparseInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sc"),
        field_name: "sv".into(),
        doc_id: "d1".into(),
        entries: vec![(10, 0.5)],
    });
    let records = append_via_autocommit(&[plan]);
    let mut h = make_core();
    h.core.floors.replay_floors.sparse_vector.set(
        crate::data::executor::applied_prefix::ReplayStamp::through(records[0].header.lsn),
    );
    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());
    assert!(
        !h.core.sparse_vector_indexes.contains_key(&sparse_key("sv")),
        "the checkpoint holds the insert, so replay does not apply it again"
    );
}

#[test]
fn sparse_delete_survives_wal_replay() {
    let insert = PhysicalPlan::Vector(VectorOp::SparseInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sc"),
        field_name: "sv".into(),
        doc_id: "d1".into(),
        entries: vec![(10, 0.5)],
    });
    let delete = PhysicalPlan::Vector(VectorOp::SparseDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sc"),
        field_name: "sv".into(),
        doc_id: "d1".into(),
    });
    let records = append_via_autocommit(&[insert, delete]);
    let mut h = make_core();
    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());
    let doc_count = h
        .core
        .sparse_vector_indexes
        .get(&sparse_key("sv"))
        .map(|i| i.doc_count())
        .unwrap_or(0);
    assert_eq!(
        doc_count, 0,
        "the deleted sparse document must stay deleted"
    );
}

fn mv_index_key() -> (DatabaseId, TenantId, String) {
    CoreLoop::vector_index_key(DatabaseId::DEFAULT.as_u64(), TID, "mc", "mv")
}

#[test]
fn multi_vector_insert_survives_wal_replay() {
    let plan = PhysicalPlan::Vector(VectorOp::MultiVectorInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "mc"),
        field_name: "mv".into(),
        document_surrogate: Surrogate::new(7),
        pk_bytes: None,
        vectors: vec![1.0, 2.0, 3.0, 4.0], // 2 vectors of dim 2
        count: 2,
        dim: 2,
    });
    let records = append_via_autocommit(&[plan]);
    let mut h = make_core();
    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());
    let coll = h
        .core
        .vector_collections
        .get(&mv_index_key())
        .expect("multi-vector collection rebuilt from WAL");
    assert_eq!(coll.len(), 2, "both document vectors must be recovered");
    assert!(
        coll.multi_doc_map.contains_key(&Surrogate::new(7)),
        "the multi-vector document grouping must be reconstructed"
    );
}

#[test]
fn multi_vector_delete_survives_wal_replay() {
    let insert = PhysicalPlan::Vector(VectorOp::MultiVectorInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "mc"),
        field_name: "mv".into(),
        document_surrogate: Surrogate::new(7),
        pk_bytes: None,
        vectors: vec![1.0, 2.0, 3.0, 4.0],
        count: 2,
        dim: 2,
    });
    let delete = PhysicalPlan::Vector(VectorOp::MultiVectorDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "mc"),
        field_name: "mv".into(),
        document_surrogate: Surrogate::new(7),
    });
    let records = append_via_autocommit(&[insert, delete]);
    let mut h = make_core();
    h.core
        .replay_vector_extended_wal(&records, 1, &nodedb_wal::TombstoneSet::new());
    let coll = h
        .core
        .vector_collections
        .get(&mv_index_key())
        .expect("collection present");
    assert!(
        !coll.multi_doc_map.contains_key(&Surrogate::new(7)),
        "the deleted multi-vector document must stay deleted"
    );
}
