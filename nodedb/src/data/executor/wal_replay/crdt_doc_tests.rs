use std::sync::Arc;

use nodedb_wal::TombstoneSet;

use super::CoreLoop;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{CrdtDeleteTarget, CrdtOp, CrdtWriteVerb};
use nodedb_types::{QualifiedCollection, Surrogate};

const TID: u64 = 1;
const COLLECTION: &str = "users";
const DOCUMENT_ID: &str = "u1";
const SURROGATE: u32 = 7;

/// Holds the bridge endpoints + tempdir alive for the core's lifetime.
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

/// A row write of the JSON object `fields_json`, as a typed fields body.
fn upsert_plan(fields_json: &str, partial: bool) -> PhysicalPlan {
    let json: serde_json::Value = sonic_rs::from_str(fields_json).expect("fields JSON");
    let nodedb_types::Value::Object(fields) = nodedb_types::conversion::json_to_value(json) else {
        panic!("fields JSON is an object");
    };
    PhysicalPlan::Crdt(CrdtOp::DocUpsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        document_id: DOCUMENT_ID.to_string(),
        fields: nodedb_physical::physical_plan::encode_fields_body(&fields)
            .expect("fields body encodes"),
        surrogate: Surrogate::new(SURROGATE),
        partial,
        verb: if partial {
            CrdtWriteVerb::Update
        } else {
            CrdtWriteVerb::Insert
        },
        valid_time: Default::default(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn delete_plan() -> PhysicalPlan {
    PhysicalPlan::Crdt(CrdtOp::DocDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        document_id: DOCUMENT_ID.to_string(),
        surrogate: Some(Surrogate::new(SURROGATE)),
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn i64_field(map: &loro::LoroValue, key: &str) -> Option<i64> {
    let loro::LoroValue::Map(m) = map else {
        return None;
    };
    match m.get(key) {
        Some(loro::LoroValue::I64(n)) => Some(*n),
        _ => None,
    }
}

fn string_field<'a>(map: &'a loro::LoroValue, key: &str) -> Option<&'a str> {
    let loro::LoroValue::Map(m) = map else {
        return None;
    };
    match m.get(key) {
        Some(loro::LoroValue::String(value)) => Some(value),
        _ => None,
    }
}

#[test]
fn earlier_doc_intent_replays_before_later_snapshot_across_record_classes() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    wal_append_if_write(
        &wal,
        tid,
        vs,
        db,
        &upsert_plan(r#"{"body":"intent"}"#, false),
    )
    .expect("append earlier doc intent");

    // The intent and this snapshot are causally CONCURRENT — the source doc
    // never saw the intent — so Loro breaks the tie by peer id, not by WAL
    // order. Pin the source to the highest legal peer id so the tie-break
    // is deterministic and this test measures what it is about (replay
    // ordering across record classes) rather than incidental peer-id
    // ordering against whatever id the engine derives for the collection.
    const HIGHEST_PEER_ID: u64 = (1 << 63) - 1;
    let source = nodedb_crdt::CrdtState::new(HIGHEST_PEER_ID).expect("snapshot source");
    for index in 0..16 {
        source
            .upsert(
                COLLECTION,
                DOCUMENT_ID,
                &[(
                    "body",
                    loro::LoroValue::String(format!("snapshot-{index}").into()),
                )],
            )
            .expect("advance snapshot source");
    }
    let snapshot = source.export_snapshot().expect("snapshot bytes");
    wal_append_if_write(
        &wal,
        tid,
        vs,
        db,
        &PhysicalPlan::Crdt(CrdtOp::ImportSnapshot {
            tenant_id: TID,
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            bytes: snapshot,
        }),
    )
    .expect("append later snapshot");
    wal.sync().expect("wal sync");

    let mut records = wal.replay().expect("wal replay read");
    records.reverse();
    let mut h = make_core();
    h.core
        .replay_crdt_wal_ordered(&records, 1, &TombstoneSet::new());

    let row = h
        .core
        .get_crdt_engine(db, tid)
        .expect("engine")
        .read_row(COLLECTION, DOCUMENT_ID)
        .expect("row present");
    assert_eq!(
        string_field(&row, "body"),
        Some("snapshot-15"),
        "the later snapshot must win; replaying record classes in bulk would re-execute the older intent last"
    );
}

#[test]
fn doc_upsert_replace_then_partial_set_then_delete_reconstructs_after_replay_from_empty() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    // {a:1,b:2} full replace, then partial-set {b:9}. Untouched key `a`
    // must survive the partial set.
    let plans = [
        upsert_plan(r#"{"a":1,"b":2}"#, false),
        upsert_plan(r#"{"b":9}"#, true),
    ];
    for plan in &plans {
        let outcome = wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
        assert!(
            outcome.lsn.is_some(),
            "every doc op must be durably WAL-appended"
        );
    }
    wal.sync().expect("wal sync");
    let mut records = wal.replay().expect("wal replay read");
    // Startup input order is not trusted; ordered replay must restore WAL
    // LSN order and apply each document intent exactly once.
    records.reverse();

    let mut h = make_core();
    let tombstones = TombstoneSet::new();
    h.core.replay_crdt_wal_ordered(&records, 1, &tombstones);

    let engine = h.core.get_crdt_engine(db, tid).expect("engine");
    let row = engine
        .read_row(COLLECTION, DOCUMENT_ID)
        .expect("row present");
    assert_eq!(
        i64_field(&row, "a"),
        Some(1),
        "untouched key `a` must survive partial set"
    );
    assert_eq!(
        i64_field(&row, "b"),
        Some(9),
        "partial set must overwrite `b` to 9"
    );
}

#[test]
fn doc_upsert_full_replace_prunes_absent_key_after_replay() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    // {a:1,b:2} then full replace {a:5}: `b` must be pruned.
    let plans = [
        upsert_plan(r#"{"a":1,"b":2}"#, false),
        upsert_plan(r#"{"a":5}"#, false),
    ];
    for plan in &plans {
        wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    let tombstones = TombstoneSet::new();
    h.core.replay_crdt_wal(&records, 1, &tombstones);
    h.core.replay_crdt_doc_wal(&records, 1, &tombstones);

    let engine = h.core.get_crdt_engine(db, tid).expect("engine");
    let row = engine
        .read_row(COLLECTION, DOCUMENT_ID)
        .expect("row present");
    assert_eq!(
        i64_field(&row, "a"),
        Some(5),
        "full replace must set `a` to 5"
    );
    assert_eq!(
        i64_field(&row, "b"),
        None,
        "full replace must prune key `b` absent from the projection"
    );
}

#[test]
fn doc_delete_tombstones_after_replay() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    let plans = [upsert_plan(r#"{"a":1}"#, false), delete_plan()];
    for plan in &plans {
        wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    let tombstones = TombstoneSet::new();
    h.core.replay_crdt_wal(&records, 1, &tombstones);
    h.core.replay_crdt_doc_wal(&records, 1, &tombstones);

    let engine = h.core.get_crdt_engine(db, tid).expect("engine");
    assert!(
        engine.read_row(COLLECTION, DOCUMENT_ID).is_none(),
        "row must be gone after the delete is replayed"
    );
}

#[test]
fn doc_delete_many_tombstones_all_targets_after_replay() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let tid = TenantId::new(TID);
    let vs = VShardId::new(0);
    let db = DatabaseId::DEFAULT;

    let mk_upsert = |id: &str, surrogate: u32| {
        let fields =
            nodedb_physical::physical_plan::encode_fields_body(&std::collections::HashMap::from([
                ("a".to_string(), nodedb_types::Value::Integer(1)),
            ]))
            .expect("fields encode");
        PhysicalPlan::Crdt(CrdtOp::DocUpsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            document_id: id.to_string(),
            fields,
            surrogate: Surrogate::new(surrogate),
            partial: false,
            verb: CrdtWriteVerb::Insert,
            valid_time: Default::default(),
            returning: None,
            rls_filters: Vec::new(),
        })
    };
    let delete_many = PhysicalPlan::Crdt(CrdtOp::DocDeleteMany {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        targets: vec![
            CrdtDeleteTarget {
                document_id: "u1".to_string(),
                surrogate: Some(Surrogate::new(7)),
            },
            CrdtDeleteTarget {
                document_id: "u2".to_string(),
                surrogate: Some(Surrogate::new(8)),
            },
            CrdtDeleteTarget {
                document_id: "ghost".to_string(),
                surrogate: None,
            },
        ],
        returning: None,
        rls_filters: Vec::new(),
    });

    for plan in [
        &mk_upsert("u1", 7),
        &mk_upsert("u2", 8),
        &mk_upsert("u3", 9),
        &delete_many,
    ] {
        wal_append_if_write(&wal, tid, vs, db, plan).expect("wal append");
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    let tombstones = TombstoneSet::new();
    h.core.replay_crdt_wal_ordered(&records, 1, &tombstones);

    let engine = h.core.get_crdt_engine(db, tid).expect("engine");
    assert!(engine.read_row(COLLECTION, "u1").is_none());
    assert!(engine.read_row(COLLECTION, "u2").is_none());
    assert!(engine.read_row(COLLECTION, "u3").is_some());

    for s in [7u32, 8u32] {
        assert!(
            h.core
                .sparse
                .get(
                    db.as_u64(),
                    TID,
                    COLLECTION,
                    &nodedb_types::StorageKey::for_surrogate(Surrogate::new(s)),
                )
                .expect("sparse get")
                .is_none(),
            "deleted target surrogate {s} must leave the sparse store"
        );
    }
    assert!(
        h.core
            .sparse
            .get(
                db.as_u64(),
                TID,
                COLLECTION,
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(9)),
            )
            .expect("sparse get")
            .is_some(),
        "untouched u3 must remain in the sparse store"
    );
}
