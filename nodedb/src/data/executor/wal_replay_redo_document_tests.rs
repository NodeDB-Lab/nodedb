use super::*;
use crate::wal::{RedoRecord, RedoSubRecord};
use nodedb_types::Surrogate;
use nodedb_types::sync::wire::SyncProvenance;
use nodedb_wal::WalRecord;
use nodedb_wal::record::WalRecordArgs;
use std::sync::Arc;

/// Holds the bridge endpoints + tempdir alive for the core's lifetime. The
/// tests drive replay directly and never tick the event loop, so the far
/// ends are unused — they just must not be dropped.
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

fn doc_value(name: &str) -> Vec<u8> {
    let mut m = std::collections::HashMap::new();
    m.insert(
        "name".to_string(),
        nodedb_types::Value::String(name.to_string()),
    );
    nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(m)).expect("encode doc")
}

/// A document put sub-record, stamped as every producer stamps one.
fn doc_put_sub(collection: &str, surrogate: u32, name: &str) -> RedoSubRecord {
    crate::data::executor::handlers::transaction::redo_apply::test_commit::doc_put_sub_record(
        collection,
        "userpk",
        &doc_value(name),
        surrogate,
    )
}

/// A document delete sub-record, stamped as every producer stamps one.
fn doc_delete_sub(collection: &str, surrogate: u32) -> RedoSubRecord {
    crate::data::executor::handlers::transaction::redo_apply::test_commit::doc_delete_sub_record(
        collection, "userpk", surrogate,
    )
}

/// An unstamped document put sub-record: the shape of a point write's
/// pre-dispatch record.
fn unstamped_put_sub(collection: &str, surrogate: u32, name: &str) -> RedoSubRecord {
    let prov: Option<SyncProvenance> = None;
    let payload =
        zerompk::to_msgpack_vec(&(collection, "userpk", doc_value(name), prov, surrogate))
            .expect("encode document put sub-record");
    RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload,
    }
}

fn kv_put_sub_with_expiry(collection: &str, key: &[u8], expire_at_ms: u64) -> RedoSubRecord {
    // The `kv_put` shape, carrying the absolute expiry instant and a bound
    // surrogate.
    let payload = zerompk::to_msgpack_vec(&(
        "kv_put",
        collection,
        key,
        b"v".as_slice(),
        5_000u64,
        Some(expire_at_ms),
        1u32,
        Vec::<nodedb_physical::physical_plan::DeclaredColumn>::new(),
    ))
    .expect("encode kv put sub-record");
    RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload,
    }
}

fn redo_record(tenant_id: u64, vshard_id: u32, ops: Vec<RedoSubRecord>) -> WalRecord {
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
        vshard_id,
        database_id: 0,
        payload: redo.to_bytes().expect("encode redo record"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

/// A stamped document put at `sys_from`, marked a clone copy or not.
fn stamped_put_sub(surrogate: u32, name: &str, sys_from: i64, clone_copy: bool) -> RedoSubRecord {
    let prov: Option<SyncProvenance> = None;
    let payload = if clone_copy {
        zerompk::to_msgpack_vec(&(
            "notes",
            "userpk",
            doc_value(name),
            prov,
            surrogate,
            sys_from,
            i64::MIN,
            i64::MAX,
            true,
        ))
    } else {
        zerompk::to_msgpack_vec(&(
            "notes",
            "userpk",
            doc_value(name),
            prov,
            surrogate,
            sys_from,
            i64::MIN,
            i64::MAX,
        ))
    }
    .expect("encode document put sub-record");
    RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload,
    }
}

/// A clone copy of a row the target holds is skipped, and the target keeps
/// its newer user version. A copy of a row the target lacks installs at
/// the source stamp.
#[test]
fn a_clone_copy_installs_only_where_the_row_holds_no_version() {
    let mut h = make_core();
    let tomb = nodedb_wal::TombstoneSet::new();
    let user = redo_record(7, 0, vec![stamped_put_sub(42, "user", 900, false)]);
    let copies = redo_record(
        7,
        0,
        vec![
            stamped_put_sub(42, "source", 100, true),
            stamped_put_sub(43, "source", 100, true),
        ],
    );
    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&user), 1, &tomb)
        .expect("replay the user write");
    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&copies), 1, &tomb)
        .expect("replay the copies");

    let version = |surrogate: u32, cut: Option<i64>| {
        h.core
            .sparse
            .versioned_get_stamped(
                0,
                7,
                "notes",
                &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
                cut,
            )
            .expect("read")
    };
    assert_eq!(version(42, None).map(|v| v.sys_from), Some(900));
    assert_eq!(
        version(42, Some(500)),
        None,
        "the skipped copy installs no history below the user version"
    );
    let fresh = version(43, None).expect("the copied row");
    assert_eq!(fresh.sys_from, 100);
}

#[test]
fn redo_document_put_restores_row() {
    let mut h = make_core();
    let surrogate = 42u32;
    let record = redo_record(7, 0, vec![doc_put_sub("notes", surrogate, "alice")]);

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    let row_key = nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate));
    let stored = h.core.sparse.get(0, 7, "notes", &row_key).expect("get");
    assert!(
        stored.is_some(),
        "document row must be restored from redo replay"
    );
}

#[test]
fn redo_document_delete_removes_row() {
    let mut h = make_core();
    let surrogate = 42u32;
    // First materialize the row, then a redo delete removes it.
    let put = redo_record(7, 0, vec![doc_put_sub("notes", surrogate, "alice")]);
    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&put),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    let del = redo_record(7, 0, vec![doc_delete_sub("notes", surrogate)]);
    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&del),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    let row_key = nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate));
    let stored = h.core.sparse.get(0, 7, "notes", &row_key).expect("get");
    assert!(stored.is_none(), "redo delete must remove the document row");
}

#[test]
fn redo_document_put_idempotent_double_replay() {
    let mut h = make_core();
    let surrogate = 42u32;
    let record = redo_record(7, 0, vec![doc_put_sub("notes", surrogate, "alice")]);
    let tomb = nodedb_wal::TombstoneSet::new();

    // Absolute overwrite: replaying twice converges to the same single row.
    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &tomb)
        .expect("redo replay must succeed");
    let first = h
        .core
        .sparse
        .get(
            0,
            7,
            "notes",
            &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("get");
    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &tomb)
        .expect("redo replay must succeed");
    let second = h
        .core
        .sparse
        .get(
            0,
            7,
            "notes",
            &nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("get");
    assert_eq!(
        first, second,
        "document put must converge under double replay"
    );
    assert!(second.is_some());
}

#[test]
fn redo_kv_put_preserves_absolute_expiry() {
    let mut h = make_core();
    // An expiry far in the future; the exact instant must survive replay
    // rather than being recomputed as now_ms + ttl_ms.
    let expire_at_ms = crate::engine::kv::current_ms() + 3_600_000;
    let record = redo_record(
        7,
        0,
        vec![kv_put_sub_with_expiry("sessions", b"s1", expire_at_ms)],
    );

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    let now = crate::engine::kv::current_ms();
    let value = h.core.kv_engine.get(0, 7, "sessions", b"s1", now);
    assert_eq!(
        value.as_deref(),
        Some(b"v".as_slice()),
        "kv row must be restored"
    );
    let ttl = h
        .core
        .kv_engine
        .get_ttl_ms(0, 7, "sessions", b"s1", now)
        .expect("ttl present");
    // Remaining ≈ expire_at - now, i.e. close to the full hour — proving the
    // absolute instant was installed, not the 5-second relative ttl_ms.
    assert!(
        ttl > 3_000_000,
        "absolute expiry must be preserved (remaining {ttl}ms), not recomputed from ttl_ms"
    );
}

fn vector_put_sub(collection: &str, vector: Vec<f32>) -> RedoSubRecord {
    let dim = vector.len();
    let payload = crate::control::server::wal_dispatch::encode_vector_put_payload(
        collection,
        &vector,
        dim,
        "",
        nodedb_types::Surrogate::new(1),
        None,
    )
    .expect("encode vector put sub-record");
    RedoSubRecord {
        record_type: RecordType::VectorPut as u32,
        payload,
    }
}

#[test]
fn redo_vector_insert_queryable_after_rebuild() {
    let mut h = make_core();
    let record = redo_record(7, 0, vec![vector_put_sub("emb", vec![1.0, 2.0, 3.0])]);

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    let key = CoreLoop::vector_index_key(0, 7, "emb", "");
    let len = h.core.vector_collections.get(&key).map(|c| c.len());
    assert_eq!(
        len,
        Some(1),
        "vector must be present in the rebuilt HNSW index"
    );
}

/// The raw engine op `VectorCollection::insert` is append-only (it never
/// dedups), so cross-boot idempotency rests on the restored checkpoint's
/// stamp: a record it names is skipped. The stamp is set only at load, so
/// sibling sub-records sharing one `TransactionRedo` LSN all apply within
/// one replay pass. This test replays once, installs a stamp naming the
/// record as a restored checkpoint does, then replays again and asserts
/// the record is skipped, leaving one copy, not two.
#[test]
fn redo_vector_insert_idempotent_on_double_replay() {
    let mut h = make_core();
    let record = redo_record(7, 0, vec![vector_put_sub("emb", vec![1.0, 2.0, 3.0])]);
    let tomb = nodedb_wal::TombstoneSet::new();

    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &tomb)
        .expect("redo replay must succeed");

    // A checkpoint written after that replay names the record.
    let key = CoreLoop::vector_index_key(0, 7, "emb", "");
    h.core.floors.replay_floors.vector.set(
        crate::data::executor::applied_prefix::ReplayStamp::through(record.header.lsn),
    );

    h.core
        .replay_transaction_redo_wal(std::slice::from_ref(&record), 1, &tomb)
        .expect("redo replay must succeed");

    let len = h.core.vector_collections.get(&key).map(|c| c.len());
    assert_eq!(
        len,
        Some(1),
        "a record the restored checkpoint's stamp names is skipped on re-replay"
    );
}

#[test]
fn redo_replay_notes_each_record_as_applied() {
    let mut h = make_core();
    let surrogate = 99u32;
    let expire_at_ms = crate::engine::kv::current_ms() + 3_600_000;
    let put_record = redo_record(
        7,
        0,
        vec![
            doc_put_sub("notes", surrogate, "carol"),
            kv_put_sub_with_expiry("sessions", b"s1", expire_at_ms),
        ],
    );

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&put_record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    assert_eq!(
        h.core.watermark,
        crate::types::Lsn::new(1),
        "redo put replay must note its record as applied"
    );

    // A later delete at a higher LSN advances the watermark past the put.
    let delete_record = WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn: 2,
        tenant_id: 7,
        vshard_id: 0,
        database_id: 0,
        payload: RedoRecord {
            version: 1,
            ops: vec![doc_delete_sub("notes", surrogate)],
            calvin_stamp: None,
            cross_shard_applied: None,
            row_sources: Vec::new(),
            publishes: Vec::new(),
            row_changes: Vec::new(),
            user_roles: Vec::new(),
            sum_targets: Vec::new(),
            pins: Default::default(),
        }
        .to_bytes()
        .expect("encode redo record"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&delete_record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    assert_eq!(
        h.core.watermark,
        crate::types::Lsn::new(2),
        "redo delete replay must note its record as applied"
    );
}

#[test]
fn redo_mixed_kv_and_document_replays_both() {
    let mut h = make_core();
    let doc_surrogate = 5u32;
    let expire_at_ms = crate::engine::kv::current_ms() + 3_600_000;
    let record = redo_record(
        7,
        0,
        vec![
            doc_put_sub("notes", doc_surrogate, "bob"),
            kv_put_sub_with_expiry("sessions", b"s1", expire_at_ms),
        ],
    );

    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");

    let row_key = nodedb_types::StorageKey::for_surrogate(Surrogate::new(doc_surrogate));
    assert!(
        h.core
            .sparse
            .get(0, 7, "notes", &row_key)
            .expect("get")
            .is_some(),
        "document sub-record must be replayed"
    );
    let now = crate::engine::kv::current_ms();
    assert_eq!(
        h.core
            .kv_engine
            .get(0, 7, "sessions", b"s1", now)
            .as_deref(),
        Some(b"v".as_slice()),
        "kv sub-record must be replayed"
    );
}

fn bitemporal_put_sub(collection: &str, surrogate: u32, sys_from: i64) -> RedoSubRecord {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&(
        collection,
        "userpk",
        doc_value("alice"),
        prov,
        surrogate,
        sys_from,
        i64::MIN,
        i64::MAX,
    ))
    .expect("encode bitemporal put sub-record");
    RedoSubRecord {
        record_type: RecordType::Put as u32,
        payload,
    }
}

fn bitemporal_delete_sub(collection: &str, surrogate: u32, sys_from: i64) -> RedoSubRecord {
    let prov: Option<SyncProvenance> = None;
    let payload = zerompk::to_msgpack_vec(&(collection, "userpk", prov, surrogate, sys_from))
        .expect("encode bitemporal delete sub-record");
    RedoSubRecord {
        record_type: RecordType::Delete as u32,
        payload,
    }
}

/// A bitemporal redo delete carries its resolve-time system time, so two
/// independent applies of the same record (two replicas, or a replica and
/// a restart) write the tombstone at the same version key.
#[test]
fn a_bitemporal_redo_delete_tombstones_at_its_carried_system_time_on_every_apply() {
    const PUT_MS: i64 = 1_000;
    const DELETE_MS: i64 = 2_000;
    let surrogate = 42u32;
    let record = redo_record(
        7,
        0,
        vec![
            bitemporal_put_sub("hist", surrogate, PUT_MS),
            bitemporal_delete_sub("hist", surrogate, DELETE_MS),
        ],
    );
    let row_key = nodedb_types::StorageKey::for_surrogate(Surrogate::new(surrogate));

    for _replica in 0..2 {
        let mut h = make_core();
        h.core
            .replay_transaction_redo_wal(
                std::slice::from_ref(&record),
                1,
                &nodedb_wal::TombstoneSet::new(),
            )
            .expect("redo replay must succeed");
        let before = h
            .core
            .sparse
            .versioned_get_as_of(0, 7, "hist", &row_key, Some(DELETE_MS - 1), None)
            .expect("read before the tombstone");
        assert!(
            before.is_some(),
            "the row is live before the carried tombstone"
        );
        let at = h
            .core
            .sparse
            .versioned_get_as_of(0, 7, "hist", &row_key, Some(DELETE_MS), None)
            .expect("read at the tombstone");
        assert!(
            at.is_none(),
            "the tombstone sits at the carried system time, not a locally minted one"
        );
        assert!(
            h.core.apply_scope.bitemporal_stamps.is_empty(),
            "the carried stamp is scoped to its own apply"
        );
    }
}

/// A replayed version stamped ahead of the local clock folds into it, so
/// the next local write stamps above the replayed version.
#[test]
fn a_replayed_ordinal_ahead_of_the_clock_keeps_later_stamps_above_it() {
    let mut h = make_core();
    let ahead = h.core.hlc.next_ordinal().saturating_add(1_000_000_000_000);
    let record = redo_record(7, 0, vec![bitemporal_put_sub("hist", 42, ahead)]);
    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&record),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");
    assert!(h.core.bitemporal_ordinal() > ahead);
}

/// A document put or delete record under `Surrogate::ZERO` names no row:
/// the committed apply refuses it through `replay_record_unapplied` and
/// stores nothing under the `ZERO` key.
#[test]
fn a_document_record_under_zero_is_refused_and_writes_nothing() {
    use crate::data::executor::handlers::transaction::redo_apply::test_commit::{
        doc_delete_sub_record, doc_put_sub_record,
    };
    use nodedb_physical::physical_plan::RedoOrigin;

    let mut h = make_core();
    let put = doc_put_sub_record("notes", "unbound", &doc_value("alice"), 0);
    let (_, error) = h
        .core
        .install_from_for_test(7, 10, vec![put], RedoOrigin::Commit);
    assert!(error.is_some(), "a put under ZERO is refused");
    let zero_key = nodedb_types::StorageKey::for_surrogate(Surrogate::ZERO);
    assert!(
        h.core
            .sparse
            .get(0, 7, "notes", &zero_key)
            .expect("get")
            .is_none(),
        "nothing is stored under the ZERO key"
    );

    let delete = doc_delete_sub_record("notes", "unbound", 0);
    let (_, error) = h
        .core
        .install_from_for_test(7, 11, vec![delete], RedoOrigin::Commit);
    assert!(error.is_some(), "a delete under ZERO is refused");
}

/// Restart replay skips an unstamped document put on every collection:
/// it is a point write's pre-dispatch record, whose stamped image carries
/// the row. The stamped image lands the row once, at its own key, so the
/// replay adds no version the live write did not write.
#[test]
fn an_unstamped_put_is_skipped_and_its_stamped_image_lands_once() {
    let mut h = make_core();
    let row_key = nodedb_types::StorageKey::for_surrogate(Surrogate::new(42));
    let alone = redo_record(7, 0, vec![unstamped_put_sub("plain", 42, "alice")]);
    h.core
        .replay_transaction_redo_wal(
            std::slice::from_ref(&alone),
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay must succeed");
    assert!(
        h.core
            .sparse
            .get(0, 7, "plain", &row_key)
            .expect("get")
            .is_none(),
        "an unstamped record writes nothing"
    );

    let stamp = crate::data::executor::handlers::transaction::redo_apply::test_commit::test_stamp();
    let both = redo_record(
        7,
        0,
        vec![
            unstamped_put_sub("plain", 42, "alice"),
            bitemporal_put_sub("plain", 42, stamp),
        ],
    );
    for _ in 0..2 {
        h.core
            .replay_transaction_redo_wal(
                std::slice::from_ref(&both),
                1,
                &nodedb_wal::TombstoneSet::new(),
            )
            .expect("redo replay must succeed");
        assert_eq!(
            h.core
                .sparse
                .versioned_latest_sys_from(0, 7, "plain", &row_key)
                .expect("read version"),
            Some(stamp),
            "the row's newest version is the stamped image's, on every replay"
        );
    }
}

/// A committed-redo install refuses an unstamped document put: no
/// producer writes one into a redo.
#[test]
fn a_committed_redo_install_refuses_an_unstamped_put() {
    use nodedb_physical::physical_plan::RedoOrigin;

    let mut h = make_core();
    let (_, error) = h.core.install_from_for_test(
        7,
        10,
        vec![unstamped_put_sub("plain", 42, "alice")],
        RedoOrigin::Commit,
    );
    assert!(error.is_some(), "an unstamped put is refused");
    let row_key = nodedb_types::StorageKey::for_surrogate(Surrogate::new(42));
    assert!(
        h.core
            .sparse
            .get(0, 7, "plain", &row_key)
            .expect("get")
            .is_none()
    );
}
