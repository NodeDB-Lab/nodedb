use super::CoreLoop;
use crate::types::{DatabaseId, TenantId};
use loro::LoroValue;
use nodedb_wal::record::RecordType;

/// Holds the bridge endpoints + tempdir alive for the core's lifetime.
/// The tests drive replay directly and never tick the event loop, so the
/// far ends are unused — they just must not be dropped.
struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core(core_id: usize) -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            core_id,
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

/// Build a CRDT snapshot for `tid` containing one row, then wrap it in a
/// `CrdtDelta` WAL record exactly as `append_crdt_delta` does
/// (`CrdtDeltaWalPayload` msgpack payload). Snapshot import and delta
/// apply share the same idempotent Loro `state.import`, so a snapshot rides
/// the delta record identically.
fn make_crdt_record(
    database_id: u64,
    tid: TenantId,
    vshard_id: u32,
    collection: &str,
    row_id: &str,
) -> nodedb_wal::WalRecord {
    // Build one collection's CRDT doc directly; the WAL record carries the
    // collection so replay routes the import to the matching per-collection
    // LoroDoc.
    // The record names the stored collection, and the Loro root is its bare name.
    let state = nodedb_crdt::state::CrdtState::new(0).expect("state");
    state
        .upsert(
            nodedb_types::QualifiedCollection::bare_of_stored(collection),
            row_id,
            &[("name", LoroValue::String("alice".into()))],
        )
        .expect("upsert");
    let snapshot = state.export_snapshot().expect("export");
    assert!(!snapshot.is_empty(), "snapshot must be non-empty");

    let wal_payload = crate::wal::CrdtDeltaWalPayload::new(
        snapshot,
        collection.to_string(),
        None,
        None,
        document_target(row_id, 1),
    );
    let payload = wal_payload.encode().expect("encode payload");
    nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn: 1,
        tenant_id: tid.as_u64(),
        vshard_id,
        database_id,
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

fn document_target(document_id: &str, surrogate: u32) -> crate::wal::CrdtDeltaTarget {
    crate::wal::CrdtDeltaTarget::document(
        document_id.to_owned(),
        nodedb_types::Surrogate::new(surrogate),
    )
    .expect("bound document target")
}

#[test]
fn replay_crdt_wal_restores_state() {
    let tid = TenantId::new(7);
    let record = make_crdt_record(0, tid, 0, "notes", "row1");

    // Fresh core with empty CRDT state, mimicking a restart with no
    // checkpoint — only the WAL is available.
    let mut h = make_core(0);
    let tombstones = nodedb_wal::TombstoneSet::new();

    h.core
        .replay_crdt_wal(std::slice::from_ref(&record), 1, &tombstones);

    let engine = h
        .core
        .get_crdt_engine(crate::types::DatabaseId::DEFAULT, tid)
        .expect("engine");
    assert!(
        engine.row_exists("notes", "row1"),
        "CRDT row must be restored from WAL replay"
    );
}

/// The live apply refuses a stale fenced frame before admission, so the
/// sender's mark stays put and its re-push at the same seq is admitted.
/// Replay holds the mark the same way: advancing it would turn the
/// re-push after a restart into a `Duplicate` and drop the write.
#[test]
fn replay_stale_fence_holds_authenticated_sequence_watermark() {
    let tid = TenantId::new(9);
    let provenance = nodedb_types::sync::wire::SyncProvenance {
        producer_id: 77,
        epoch: 3,
        stream_id: 5,
        seq: 11,
    };
    let state = nodedb_crdt::state::CrdtState::new(77).expect("state");
    state
        .upsert(
            "secure_notes",
            "doc",
            &[("body", LoroValue::String("signed".into()))],
        )
        .expect("upsert");
    let payload = crate::wal::CrdtDeltaWalPayload::new(
        state.export_snapshot().expect("snapshot"),
        "secure_notes".into(),
        Some(provenance.clone()),
        Some([0xee; 32]),
        document_target("doc", 1),
    )
    .with_signing(crate::wal::CrdtDeltaSigning {
        auth_user_id: 42,
        auth_device_id: provenance.producer_id,
        auth_seq_no: provenance.seq,
        delta_signature: [7; 32],
        required: true,
    });
    let record = nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn: 10,
        tenant_id: tid.as_u64(),
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: payload.encode().expect("encode"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("record");

    let mut h = make_core(0);
    h.core
        .replay_crdt_wal(&[record], 1, &nodedb_wal::TombstoneSet::new());
    assert_eq!(
        h.core
            .sync_hwm_value(provenance.producer_id, provenance.stream_id),
        0,
        "a stale fenced frame leaves the mark where the live apply left it"
    );
    assert!(!h.core.is_fail_stopped(), "a stale fence is no halt");
}

/// A signed record of `secure_notes/doc` at LSN 5, unfenced.
fn signed_record(
    tid: TenantId,
    provenance: Option<nodedb_types::sync::wire::SyncProvenance>,
    signing: crate::wal::CrdtDeltaSigning,
) -> nodedb_wal::WalRecord {
    let state = nodedb_crdt::state::CrdtState::new(77).expect("state");
    state
        .upsert(
            "secure_notes",
            "doc",
            &[("body", LoroValue::String("signed".into()))],
        )
        .expect("upsert");
    let payload = crate::wal::CrdtDeltaWalPayload::new(
        state.export_snapshot().expect("snapshot"),
        "secure_notes".into(),
        provenance,
        None,
        document_target("doc", 1),
    )
    .with_signing(signing);
    nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn: 5,
        tenant_id: tid.as_u64(),
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: payload.encode().expect("encode"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("record")
}

fn session_provenance() -> nodedb_types::sync::wire::SyncProvenance {
    nodedb_types::sync::wire::SyncProvenance {
        producer_id: 77,
        epoch: 3,
        stream_id: 5,
        seq: 11,
    }
}

fn signing(user: u64, signature: [u8; 32], required: bool) -> crate::wal::CrdtDeltaSigning {
    crate::wal::CrdtDeltaSigning {
        auth_user_id: user,
        auth_device_id: 77,
        auth_seq_no: 11,
        delta_signature: signature,
        required,
    }
}

fn doc_replayed(h: &mut CoreHarness, tid: TenantId) -> bool {
    h.core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine")
        .row_exists("secure_notes", "doc")
}

/// The writer stamps provenance on every signed record and the live apply
/// applied it, so a signed record without provenance halts replay.
#[test]
fn a_signed_record_without_provenance_halts_replay() {
    let tid = TenantId::new(21);
    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[signed_record(tid, None, signing(42, [7; 32], true))],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    assert!(h.core.is_fail_stopped());
    assert!(h.core.replay_halt_error().is_some());
}

/// The writer copies one producer id and seq into the provenance and the
/// signing fields, so a record where they disagree halts replay.
#[test]
fn a_signed_record_with_disagreeing_metadata_halts_replay() {
    let tid = TenantId::new(22);
    let mut provenance = session_provenance();
    provenance.seq = 12;
    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[signed_record(
            tid,
            Some(provenance),
            signing(42, [7; 32], true),
        )],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    assert!(h.core.is_fail_stopped());
    assert!(!doc_replayed(&mut h, tid));
}

/// The live apply reads no user id from the signing fields, so a record
/// whose user id is zero applied live and applies on replay.
#[test]
fn a_signed_record_with_a_zero_user_id_replays() {
    let tid = TenantId::new(23);
    let provenance = session_provenance();
    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[signed_record(
            tid,
            Some(provenance.clone()),
            signing(0, [7; 32], true),
        )],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    assert!(!h.core.is_fail_stopped());
    assert!(doc_replayed(&mut h, tid));
    assert_eq!(
        h.core
            .sync_hwm_value(provenance.producer_id, provenance.stream_id),
        provenance.seq
    );
}

/// A required signature that is absent made the live apply refuse the
/// delta as malformed and advance the mark. Replay reaches the same
/// refusal: nothing applies, the mark advances, and replay continues.
#[test]
fn a_record_missing_its_required_signature_replays_as_its_live_refusal() {
    let tid = TenantId::new(24);
    let provenance = session_provenance();
    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[signed_record(
            tid,
            Some(provenance.clone()),
            signing(42, [0; 32], true),
        )],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    assert!(!h.core.is_fail_stopped());
    assert!(!doc_replayed(&mut h, tid));
    assert_eq!(
        h.core
            .sync_hwm_value(provenance.producer_id, provenance.stream_id),
        provenance.seq
    );
}

/// An unsigned `secure_notes/doc` record at LSN 5 that carries `delta`
/// under the session's provenance.
fn provenance_record(tid: TenantId, delta: Vec<u8>) -> nodedb_wal::WalRecord {
    let payload = crate::wal::CrdtDeltaWalPayload::new(
        delta,
        "secure_notes".into(),
        Some(session_provenance()),
        None,
        document_target("doc", 1),
    );
    nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn: 5,
        tenant_id: tid.as_u64(),
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: payload.encode().expect("encode"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("record")
}

/// Delta bytes that do not decode made the live apply refuse the delta
/// as malformed and advance the mark. Replay reaches the same refusal:
/// nothing applies, the mark advances, and replay continues.
#[test]
fn a_malformed_delta_replays_as_its_live_refusal() {
    let tid = TenantId::new(25);
    let provenance = session_provenance();
    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[provenance_record(tid, b"not a loro delta".to_vec())],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    assert!(!h.core.is_fail_stopped());
    assert!(!doc_replayed(&mut h, tid));
    assert_eq!(
        h.core
            .sync_hwm_value(provenance.producer_id, provenance.stream_id),
        provenance.seq
    );
}

/// A delta whose predecessors were absent made the live apply hold the
/// mark for the sender's re-push. Replay in LSN order meets the same
/// absence: nothing applies, the mark holds, and replay continues. The
/// re-push lands at a later LSN once the predecessors arrived.
#[test]
fn a_delta_missing_its_predecessors_replays_as_its_live_hold() {
    let tid = TenantId::new(26);
    let source = nodedb_crdt::state::CrdtState::new(77).expect("state");
    source
        .upsert(
            "secure_notes",
            "doc",
            &[("body", LoroValue::String("base".into()))],
        )
        .expect("base write");
    let base_vv = source.oplog_version_vector();
    source
        .upsert(
            "secure_notes",
            "doc",
            &[("body", LoroValue::String("next".into()))],
        )
        .expect("next write");
    let dependent = source
        .export_updates_since(&base_vv)
        .expect("dependent delta");
    let provenance = session_provenance();
    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[provenance_record(tid, dependent)],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    assert!(!h.core.is_fail_stopped(), "a held delta is no halt");
    assert!(!doc_replayed(&mut h, tid));
    assert_eq!(
        h.core
            .sync_hwm_value(provenance.producer_id, provenance.stream_id),
        0,
        "the mark stays where the live apply held it"
    );
}

/// The WAL writer's own record for an apply carries the row's surrogate,
/// and a restart replay rebuilds the row's projection under that identity.
#[test]
fn a_written_apply_keeps_its_identity_across_replay() {
    let tid = TenantId::new(12);
    let db = DatabaseId::DEFAULT;
    let collection = "notes";
    let surrogate = nodedb_types::Surrogate::new(4_321);
    let source = nodedb_crdt::state::CrdtState::new(5).expect("source state");
    source
        .upsert(
            collection,
            "doc",
            &[("body", LoroValue::String("kept".into()))],
        )
        .expect("write");
    let plan = nodedb_physical::physical_plan::CrdtOp::Apply {
        collection: nodedb_types::QualifiedCollection::new(db, collection),
        document_id: "doc".into(),
        delta: source.export_snapshot().expect("snapshot"),
        peer_id: 5,
        mutation_id: 1,
        surrogate,
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    };
    let (_, payload) = crate::control::server::wal_dispatch::encode_crdt_op_record(&plan)
        .expect("encode")
        .expect("an apply writes a record");
    let record = nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn: 4,
        tenant_id: tid.as_u64(),
        vshard_id: 0,
        database_id: db.as_u64(),
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");

    let mut h = make_core(0);
    h.core
        .replay_crdt_wal(&[record], 1, &nodedb_wal::TombstoneSet::new());

    let sparse_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
    assert!(
        h.core
            .sparse
            .get(db.as_u64(), tid.as_u64(), collection, &sparse_key)
            .expect("sparse read")
            .is_some(),
        "replay must project the row under the surrogate its record carries"
    );
}

/// The WAL record the writer appends for an apply of `delta` to
/// `notes/doc` at `lsn`.
fn notes_apply_record(
    tid: TenantId,
    surrogate: nodedb_types::Surrogate,
    delta: Vec<u8>,
    lsn: u64,
) -> nodedb_wal::WalRecord {
    let db = DatabaseId::DEFAULT;
    let plan = nodedb_physical::physical_plan::CrdtOp::Apply {
        collection: nodedb_types::QualifiedCollection::new(db, "notes"),
        document_id: "doc".into(),
        delta,
        peer_id: 5,
        mutation_id: lsn,
        surrogate,
        provenance: None,
        constraint_version_required: 0,
        expected_frontier_digest: None,
        valid_time: Default::default(),
    };
    let (_, payload) = crate::control::server::wal_dispatch::encode_crdt_op_record(&plan)
        .expect("encode")
        .expect("an apply writes a record");
    nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn,
        tenant_id: tid.as_u64(),
        vshard_id: 0,
        database_id: db.as_u64(),
        payload,
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

/// Every stored version of the `notes` row `surrogate` names.
fn notes_versions(h: &CoreHarness, tid: TenantId, surrogate: nodedb_types::Surrogate) -> usize {
    let key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
    let mut versions = 0;
    h.core
        .sparse
        .versioned_for_each_version(
            DatabaseId::DEFAULT.as_u64(),
            tid.as_u64(),
            "notes",
            |row, _, _| {
                if *row == key {
                    versions += 1;
                }
                Ok(())
            },
        )
        .expect("scan versions");
    versions
}

/// A restart replays an upsert delta and then the delta that deletes the
/// row. Replay re-derives the tombstone its live apply wrote, so the row
/// stays deleted. A second replay of the delete imports nothing and adds
/// no version.
#[test]
fn a_replayed_delete_delta_tombstones_the_projected_row() {
    let tid = TenantId::new(13);
    let surrogate = nodedb_types::Surrogate::new(4_322);
    let source = nodedb_crdt::state::CrdtState::new(5).expect("source state");
    source
        .upsert(
            "notes",
            "doc",
            &[("body", LoroValue::String("gone".into()))],
        )
        .expect("write");
    let upsert = source.export_snapshot().expect("snapshot");
    let before_delete = source.oplog_version_vector();
    source.delete("notes", "doc").expect("delete");
    let delete = source
        .export_updates_since(&before_delete)
        .expect("delete delta");
    let records = [
        notes_apply_record(tid, surrogate, upsert, 4),
        notes_apply_record(tid, surrogate, delete, 5),
    ];

    let mut h = make_core(0);
    h.core
        .replay_crdt_wal(&records, 1, &nodedb_wal::TombstoneSet::new());

    assert!(!h.core.is_fail_stopped(), "the replay applies both records");
    let sparse_key = crate::engine::document::store::StorageKey::for_surrogate(surrogate);
    assert!(
        h.core
            .sparse
            .get(
                DatabaseId::DEFAULT.as_u64(),
                tid.as_u64(),
                "notes",
                &sparse_key
            )
            .expect("sparse read")
            .is_none(),
        "the replayed delete closes the projected row"
    );
    assert_eq!(
        notes_versions(&h, tid, surrogate),
        2,
        "the row holds its put version and its tombstone"
    );

    h.core
        .replay_crdt_wal(&records[1..], 1, &nodedb_wal::TombstoneSet::new());
    assert_eq!(
        notes_versions(&h, tid, surrogate),
        2,
        "a delete replayed twice adds no version"
    );
}

#[test]
fn replay_skips_stale_fence_then_applies_correctly_fenced_retry() {
    let tid = TenantId::new(11);
    let db = DatabaseId::DEFAULT;
    let collection = "notes";
    let source = nodedb_crdt::state::CrdtState::new(1).expect("source state");
    source
        .upsert(
            collection,
            "doc",
            &[("body", LoroValue::String("base".into()))],
        )
        .expect("base write");
    let base_snapshot = source.export_snapshot().expect("base snapshot");
    let base = crate::wal::CrdtDeltaWalPayload::new(
        base_snapshot,
        collection.into(),
        None,
        None,
        document_target("doc", 1),
    );

    let frontier = nodedb_crdt::state::frontier_digest::domain_frontier_digest(
        tid.as_u64(),
        db.as_u64(),
        collection,
        Some(&source),
    );
    let base_vv = source.oplog_version_vector();
    source
        .upsert(
            collection,
            "doc",
            &[("body", LoroValue::String("retry".into()))],
        )
        .expect("retry write");
    let retry_delta = source.export_updates_since(&base_vv).expect("retry delta");
    let stale = crate::wal::CrdtDeltaWalPayload::new(
        retry_delta.clone(),
        collection.into(),
        None,
        Some([0xde; 32]),
        document_target("doc", 1),
    );
    let retry = crate::wal::CrdtDeltaWalPayload::new(
        retry_delta,
        collection.into(),
        None,
        Some(frontier),
        document_target("doc", 1),
    );
    let record = |lsn, payload: crate::wal::CrdtDeltaWalPayload| {
        nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
            record_type: RecordType::CrdtDelta as u32,
            lsn,
            tenant_id: tid.as_u64(),
            vshard_id: 0,
            database_id: db.as_u64(),
            payload: payload.encode().expect("encode payload"),
            encryption_key: None,
            preamble_bytes: None,
        })
        .expect("wal record")
    };

    let mut h = make_core(0);
    h.core.replay_crdt_wal(
        &[record(1, base), record(2, stale), record(3, retry)],
        1,
        &nodedb_wal::TombstoneSet::new(),
    );
    let engine = h.core.get_crdt_engine(db, tid).expect("replayed engine");
    let row = engine
        .read_row(collection, "doc")
        .expect("retry row must exist");
    let LoroValue::Map(fields) = row else {
        panic!("retry row must be a map");
    };
    assert_eq!(
        fields.get("body"),
        Some(&LoroValue::String("retry".into())),
        "stale fenced record must be a no-op while matching retry applies"
    );
    let sparse_key =
        crate::engine::document::store::StorageKey::for_surrogate(nodedb_types::Surrogate::new(1));
    assert!(
        h.core
            .sparse
            .get(db.as_u64(), tid.as_u64(), collection, &sparse_key)
            .expect("sparse read")
            .is_some(),
        "matching fenced retry must rebuild its sparse projection"
    );
    assert_eq!(
        h.core.watermark,
        crate::types::Lsn::new(3),
        "the matching fenced retry is noted as applied"
    );
}

#[test]
fn replay_crdt_wal_honors_database_scoped_collection_tombstones() {
    let tid = TenantId::new(7);
    let dropped_db = crate::types::DatabaseId::new(1);
    let retained_db = crate::types::DatabaseId::new(2);
    // Records in a named database carry the database-qualified name.
    let dropped_name = nodedb_types::QualifiedCollection::new(dropped_db, "notes");
    let retained_name = nodedb_types::QualifiedCollection::new(retained_db, "notes");
    let dropped = make_crdt_record(1, tid, 0, dropped_name.as_str(), "dropped-row");
    let retained = make_crdt_record(2, tid, 0, retained_name.as_str(), "retained-row");
    // The tombstone names the collection by its bare catalog name.
    let mut tombstones = nodedb_wal::TombstoneSet::new();
    tombstones.insert(
        nodedb_types::CollectionKey::from_bare(dropped_db, "notes"),
        tid.as_u64(),
        2,
    );

    let mut h = make_core(0);
    h.core.replay_crdt_wal(&[dropped, retained], 1, &tombstones);

    let dropped_engine = h
        .core
        .get_crdt_engine(crate::types::DatabaseId::new(1), tid)
        .expect("dropped database engine");
    assert!(!dropped_engine.row_exists(dropped_name.as_str(), "dropped-row"));
    let retained_engine = h
        .core
        .get_crdt_engine(crate::types::DatabaseId::new(2), tid)
        .expect("retained database engine");
    assert!(retained_engine.row_exists(retained_name.as_str(), "retained-row"));
}

#[test]
fn replay_crdt_wal_skips_other_cores() {
    // vshard 1 with num_cores 2 routes to core 1, so core 0 must skip it.
    let tid = TenantId::new(9);
    let record = make_crdt_record(0, tid, 1, "notes", "row1");

    let mut h = make_core(0);
    let tombstones = nodedb_wal::TombstoneSet::new();
    h.core
        .replay_crdt_wal(std::slice::from_ref(&record), 2, &tombstones);

    let engine = h
        .core
        .get_crdt_engine(crate::types::DatabaseId::DEFAULT, tid)
        .expect("engine");
    assert!(
        !engine.row_exists("notes", "row1"),
        "core 0 must not replay a record routed to core 1"
    );
}

/// A `users` row record at `lsn` whose delta sets `email`. The row's
/// surrogate is its producing peer, so each row carries its own identity.
fn email_record(
    tid: TenantId,
    row_id: &str,
    email: &str,
    peer: u64,
    lsn: u64,
) -> nodedb_wal::WalRecord {
    let state = nodedb_crdt::state::CrdtState::new(peer).expect("state");
    state
        .upsert(
            "users",
            row_id,
            &[("email", LoroValue::String(email.into()))],
        )
        .expect("upsert");
    let payload = crate::wal::CrdtDeltaWalPayload::new(
        state.export_snapshot().expect("snapshot"),
        "users".into(),
        None,
        None,
        document_target(row_id, u32::try_from(peer).expect("peer fits a surrogate")),
    )
    .with_peer_id(peer);
    nodedb_wal::WalRecord::new(nodedb_wal::WalRecordArgs {
        record_type: RecordType::CrdtDelta as u32,
        lsn,
        tenant_id: tid.as_u64(),
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: payload.encode().expect("encode"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("record")
}

/// A record whose delta a constraint rejects leaves one stored entry,
/// however often it replays.
#[test]
fn a_replayed_rejection_stores_one_dead_letter_for_its_record() {
    let tid = TenantId::new(7);
    let mut h = make_core(0);
    {
        let engine = h
            .core
            .get_crdt_engine(DatabaseId::DEFAULT, tid)
            .expect("engine");
        assert!(
            engine
                .set_collection_constraints(
                    "users",
                    1,
                    vec![nodedb_crdt::Constraint {
                        name: "users_email_unique".into(),
                        collection: "users".into(),
                        field: "email".into(),
                        kind: nodedb_crdt::ConstraintKind::Unique,
                    }],
                )
                .expect("constraint install")
        );
        engine
            .set_collection_policy_typed("users", nodedb_crdt::policy::CollectionPolicy::strict());
    }
    let tombstones = nodedb_wal::TombstoneSet::new();
    let records = [
        email_record(tid, "a", "x@y.com", 2, 19),
        email_record(tid, "b", "x@y.com", 3, 20),
    ];
    h.core.replay_crdt_wal(&records, 1, &tombstones);
    h.core.replay_crdt_wal(&records[1..], 1, &tombstones);

    let entries: Vec<_> = h
        .core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine")
        .dead_letters()
        .cloned()
        .collect();
    assert_eq!(entries.len(), 1);
    assert_eq!(entries[0].source_lsn, Some(20));
    assert_eq!(entries[0].peer_id, 3, "the entry names the producing peer");
    assert_eq!(
        h.core
            .sparse
            .load_crdt_dead_letters(DatabaseId::DEFAULT.as_u64(), tid.as_u64())
            .expect("load"),
        entries
    );
}

/// A core whose `users` collection refuses a second row with one email.
fn unique_email_core(tid: TenantId) -> CoreHarness {
    let mut h = make_core(0);
    let engine = h
        .core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine");
    assert!(
        engine
            .set_collection_constraints(
                "users",
                1,
                vec![nodedb_crdt::Constraint {
                    name: "users_email_unique".into(),
                    collection: "users".into(),
                    field: "email".into(),
                    kind: nodedb_crdt::ConstraintKind::Unique,
                }],
            )
            .expect("constraint install")
    );
    engine.set_collection_policy_typed("users", nodedb_crdt::policy::CollectionPolicy::strict());
    h
}

/// The newest WAL record replay noted as applied, `None` before any.
fn replayed_through(h: &CoreHarness) -> Option<crate::types::Lsn> {
    (h.core.watermark > crate::types::Lsn::ZERO).then_some(h.core.watermark)
}

/// A replayed rejection the full queue refuses stops replay at its
/// record: only the record holds the delta, so it stays uncovered.
#[test]
fn a_replayed_rejection_the_full_queue_refuses_halts_replay() {
    let tid = TenantId::new(7);
    let mut h = unique_email_core(tid);
    let tombstones = nodedb_wal::TombstoneSet::new();
    h.core
        .replay_crdt_wal(&[email_record(tid, "a", "x@y.com", 2, 19)], 1, &tombstones);
    let capacity = h
        .core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine")
        .fill_dead_letter_queue_for_test();

    h.core
        .replay_crdt_wal(&[email_record(tid, "b", "x@y.com", 3, 20)], 1, &tombstones);

    assert!(h.core.replay_halt_error().is_some(), "replay stopped");
    let engine = h
        .core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine");
    assert_eq!(engine.dead_letters().count(), capacity, "nothing queued");
    assert!(!engine.row_exists("users", "b"));
    assert!(
        h.core
            .sparse
            .load_crdt_dead_letters(DatabaseId::DEFAULT.as_u64(), tid.as_u64())
            .expect("load")
            .is_empty()
    );
    assert_eq!(
        replayed_through(&h),
        Some(crate::types::Lsn::new(19)),
        "the refused record is not counted as replayed"
    );
}

/// A replayed rejection whose entry the store refuses stops replay at
/// its record, and the queue keeps no entry storage lacks.
#[test]
fn a_replayed_rejection_the_store_refuses_halts_replay() {
    let tid = TenantId::new(7);
    let mut h = unique_email_core(tid);
    let tombstones = nodedb_wal::TombstoneSet::new();
    h.core
        .replay_crdt_wal(&[email_record(tid, "a", "x@y.com", 2, 19)], 1, &tombstones);
    h.core.sparse.break_crdt_dead_letter_table_for_test();

    h.core
        .replay_crdt_wal(&[email_record(tid, "b", "x@y.com", 3, 20)], 1, &tombstones);

    assert!(h.core.replay_halt_error().is_some(), "replay stopped");
    let engine = h
        .core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine");
    assert_eq!(engine.dead_letters().count(), 0, "nothing queued");
    assert_eq!(replayed_through(&h), Some(crate::types::Lsn::new(19)));
}

/// A record whose stored entry the engine restored replays as that
/// rejection, so a queue full of restored entries does not stop replay.
#[test]
fn a_replayed_record_with_a_restored_entry_replays_under_a_full_queue() {
    let tid = TenantId::new(7);
    let mut h = unique_email_core(tid);
    let tombstones = nodedb_wal::TombstoneSet::new();
    let records = [
        email_record(tid, "a", "x@y.com", 2, 19),
        email_record(tid, "b", "x@y.com", 3, 20),
    ];
    h.core.replay_crdt_wal(&records, 1, &tombstones);
    h.core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine")
        .fill_dead_letter_queue_for_test();

    h.core.replay_crdt_wal(&records[1..], 1, &tombstones);

    assert!(h.core.replay_halt_error().is_none(), "replay continued");
    let engine = h
        .core
        .get_crdt_engine(DatabaseId::DEFAULT, tid)
        .expect("engine");
    assert_eq!(
        engine
            .dead_letters()
            .filter(|entry| entry.source_lsn == Some(20))
            .count(),
        1
    );
    assert_eq!(replayed_through(&h), Some(crate::types::Lsn::new(20)));
}

/// A stored entry that does not decode fails the engine open, and replay
/// stops at the first record that needs the engine.
#[test]
fn an_undecodable_stored_entry_halts_replay() {
    let tid = TenantId::new(8);
    let mut h = make_core(0);
    h.core.sparse.put_raw_crdt_dead_letter_for_test(
        DatabaseId::DEFAULT.as_u64(),
        tid.as_u64(),
        4,
        b"\xc1",
    );

    let record = make_crdt_record(0, tid, 0, "notes", "row1");
    h.core
        .replay_crdt_wal(&[record], 1, &nodedb_wal::TombstoneSet::new());

    assert!(h.core.replay_halt_error().is_some(), "replay stopped");
    assert!(
        !h.core
            .crdt_engines
            .contains_key(&(DatabaseId::DEFAULT, tid))
    );
}
