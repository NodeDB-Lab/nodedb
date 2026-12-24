use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{KvOp, UpdateValue};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate, Value};
use nodedb_wal::TombstoneSet;

use super::CoreLoop;

const TID: u64 = 1;

/// Holds the bridge endpoints + tempdir alive for the core's lifetime.
/// The tests drive replay directly and never tick the event loop.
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

/// Append each plan through the production autocommit WAL path
/// (`wal_append_if_write`), asserting every write plan produced a
/// durable record (`Some(lsn)`) before reading the records back. This is
/// the load-bearing assertion that fails on the pre-fix code path, where
/// `InsertOnConflictUpdate` was WAL-logged via the generic `kv_put`
/// encoder and `updates` was silently discarded.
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
            "kv insert-on-conflict-update autocommit writes must produce a durable WAL record"
        );
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

fn get_value(core: &CoreLoop, collection: &str, key: &[u8]) -> Option<Vec<u8>> {
    let now_ms = crate::engine::kv::current_ms();
    core.kv_engine
        .get(DatabaseId::DEFAULT.as_u64(), TID, collection, key, now_ms)
}

fn obj_bytes(fields: &[(&str, i64)]) -> Vec<u8> {
    let map = fields
        .iter()
        .map(|(k, v)| (k.to_string(), Value::Integer(*v)))
        .collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode value")
}

#[test]
fn insert_on_conflict_update_merges_onto_existing_key_and_survives_replay() {
    let seed = obj_bytes(&[("hp", 10)]);
    let excluded = obj_bytes(&[("hp", 1)]);
    let put_p1 = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p1".to_vec(),
        value: seed.clone(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode literal"),
        ),
    )];
    let upsert = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p1".to_vec(),
        value: excluded.clone(),
        ttl_ms: 0,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        updates: updates.clone(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });

    let records = append_via_autocommit(&[put_p1, upsert]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    // Compute the expected live merge independently. `Value::Object` is
    // HashMap-backed, so msgpack key order is per-instance nondeterministic
    // (the live DP path and this replay build separate maps) — compare the
    // decoded logical value, not raw bytes.
    let existing_val = nodedb_types::value_from_msgpack(&seed).expect("decode seed");
    let excluded_val = nodedb_types::value_from_msgpack(&excluded).expect("decode excluded");
    let expected = crate::data::executor::handlers::upsert::apply_on_conflict_updates(
        existing_val,
        &excluded_val,
        &updates,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .unwrap();

    let stored = get_value(&h.core, "players", b"p1").expect("value present after replay");
    let stored_val = nodedb_types::value_from_msgpack(&stored).expect("decode stored value");
    assert_eq!(
        stored_val, expected,
        "insert-on-conflict-update onto an existing key must replay to the same value \
         live apply_on_conflict_updates produces, not the pre-merge excluded value"
    );
}

/// The live write binds the row to its surrogate, and restart replay
/// binds the same one, on both the insert and the merge branch.
#[test]
fn insert_on_conflict_update_identity_survives_replay() {
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode literal"),
        ),
    )];
    let upsert = |key: &[u8], surrogate: u32| {
        PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
            key: key.to_vec(),
            value: obj_bytes(&[("hp", 1)]),
            ttl_ms: 0,
            zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
            updates: updates.clone(),
            surrogate: Surrogate::new(surrogate),
            rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: Vec::new(),
        })
    };
    // `fresh` takes the insert branch. `p1` is written twice, so its
    // second record takes the merge branch.
    let records =
        append_via_autocommit(&[upsert(b"fresh", 41), upsert(b"p1", 42), upsert(b"p1", 42)]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let did = DatabaseId::DEFAULT.as_u64();
    for (key, surrogate) in [(b"fresh".as_slice(), 41), (b"p1".as_slice(), 42)] {
        assert_eq!(
            h.core
                .kv_engine
                .key_for_surrogate(did, TID, "players", Surrogate::new(surrogate)),
            Some(key.to_vec()),
            "the replayed row must resolve through the surrogate the live write bound"
        );
    }
}

#[test]
fn insert_on_conflict_update_onto_absent_key_installs_value_verbatim() {
    let excluded = obj_bytes(&[("hp", 100)]);
    let updates = vec![(
        "mana".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::Integer(5)).expect("encode literal"),
        ),
    )];
    let upsert = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"fresh".to_vec(),
        value: excluded.clone(),
        ttl_ms: 0,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        updates,
        surrogate: Surrogate::new(3),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });

    let records = append_via_autocommit(&[upsert]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "players", b"fresh"),
        Some(excluded),
        "insert-on-conflict-update against an absent key must install the incoming value \
         verbatim, matching the live handler's insert branch"
    );
}

/// Replay a raw-body seed `Put` followed by an `ON CONFLICT DO UPDATE SET
/// value = EXCLUDED.value` and return the stored bytes.
fn replay_raw_overwrite(seed: &[u8], incoming: &[u8]) -> Vec<u8> {
    let put = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "raw"),
        key: b"k".to_vec(),
        value: seed.to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let upsert = PhysicalPlan::Kv(KvOp::InsertOnConflictUpdate {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "raw"),
        key: b"k".to_vec(),
        value: incoming.to_vec(),
        ttl_ms: 0,
        zero_ttl: nodedb_physical::physical_plan::KvZeroTtl::Preserve,
        updates: vec![(
            "value".to_string(),
            UpdateValue::Expr(nodedb_query::SqlExpr::ExcludedColumn("value".to_string())),
        )],
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });
    let records = append_via_autocommit(&[put, upsert]);
    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());
    get_value(&h.core, "raw", b"k").expect("value present after replay")
}

#[test]
fn raw_body_on_conflict_update_replays_as_raw_bytes() {
    // The stored body is raw scalar bytes, not msgpack. Replay must
    // merge it as `{"value": "first"}` and write the raw result back,
    // never a msgpack map and never a decode-failure skip.
    assert_eq!(
        replay_raw_overwrite(b"first", b"second-longer-value"),
        b"second-longer-value".to_vec()
    );
}

#[test]
fn raw_single_byte_body_on_conflict_update_keeps_its_shape() {
    // 0x31 is a valid msgpack fixint; the body must still be read as
    // the string "1" and written back as one raw byte.
    assert_eq!(replay_raw_overwrite(b"1", b"2"), b"2".to_vec());
}

#[test]
fn insert_on_conflict_update_decode_failure_is_skipped_not_panicking() {
    // A payload with a mismatched discriminator (and thus a shape no
    // arm decodes as `kv_insert_on_conflict_update`) must be reported as
    // `None` up the try-arm chain, never panic, so `replay_kv_wal` moves
    // on to the next candidate arm / record.
    let bogus = zerompk::to_msgpack_vec(&("kv_put", "players", b"p1", b"v1", 0u64))
        .expect("encode bogus payload");

    let mut h = make_core();
    let result = h.core.try_replay_kv_insert_on_conflict_update(
        &bogus,
        TID,
        DatabaseId::DEFAULT.as_u64(),
        0,
        1,
        &TombstoneSet::new(),
    );
    assert_eq!(
        result, None,
        "a non-kv_insert_on_conflict_update-shaped payload must return None, not panic \
         or fabricate a value"
    );
}

#[path = "wal_replay_kv_insert_conflict_ttl_tests.rs"]
mod ttl;
