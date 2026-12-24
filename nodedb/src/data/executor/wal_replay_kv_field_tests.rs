use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::KvOp;
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};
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
/// the load-bearing assertion that fails on the pre-fix code path where
/// `kv_field_set` was written but never decoded by replay.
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
            "kv field_set autocommit writes must produce a durable WAL record"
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

fn json_field_bytes(value: serde_json::Value) -> nodedb_physical::physical_plan::UpdateValue {
    nodedb_physical::physical_plan::UpdateValue::Literal(
        nodedb_types::json_to_msgpack(&value).expect("encode field value"),
    )
}

#[test]
fn kv_field_set_merges_onto_existing_document_and_survives_replay() {
    let put_p1 = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p1".to_vec(),
        value: nodedb_types::json_to_msgpack(&serde_json::json!({ "hp": 10 }))
            .expect("encode seed doc"),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let field_set = PhysicalPlan::Kv(KvOp::FieldSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p1".to_vec(),
        updates: vec![("mana".to_string(), json_field_bytes(serde_json::json!(5)))],
        surrogate: Surrogate::new(1),
        if_present: false,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });

    let records = append_via_autocommit(&[put_p1, field_set]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    // Compute the expected live merge independently, then assert replay
    // produces byte-identical bytes (not "some fields present").
    let seed =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "hp": 10 })).expect("encode seed doc");
    let expected = super::merge_field_updates(
        "players",
        b"p1",
        Some(&seed),
        &[("mana".to_string(), json_field_bytes(serde_json::json!(5)))],
        &[],
        false,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("live merge")
    .new_value;

    assert_eq!(
        get_value(&h.core, "players", b"p1"),
        Some(expected),
        "field_set merge onto an existing document must replay to the same bytes live produces"
    );
}

#[test]
fn kv_field_set_onto_absent_key_creates_from_empty_object() {
    let field_set = PhysicalPlan::Kv(KvOp::FieldSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"fresh".to_vec(),
        updates: vec![("hp".to_string(), json_field_bytes(serde_json::json!(100)))],
        surrogate: Surrogate::new(3),
        // RESP HSET semantics: proves the create-on-absent path this test names.
        if_present: false,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });

    let records = append_via_autocommit(&[field_set]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let expected = super::merge_field_updates(
        "players",
        b"fresh",
        None,
        &[("hp".to_string(), json_field_bytes(serde_json::json!(100)))],
        &[],
        false,
        &nodedb_crs::CrsContext::builtin_only(),
    )
    .expect("live merge")
    .new_value;

    assert_eq!(
        get_value(&h.core, "players", b"fresh"),
        Some(expected),
        "field_set against an absent key must replay as a create from an empty object"
    );
}

#[test]
fn kv_field_set_onto_bare_value_body_is_refused_and_replay_skips_it() {
    // A body that is not a msgpack map is a bare value (the single-`value`
    // SQL form, RESP `SET`). A field set against it is a type mismatch
    // live, so replay skips the record and the seed survives untouched.
    let put_scalar = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p2".to_vec(),
        value: b"42".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let field_set = PhysicalPlan::Kv(KvOp::FieldSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p2".to_vec(),
        updates: vec![("hp".to_string(), json_field_bytes(serde_json::json!(1)))],
        surrogate: Surrogate::new(2),
        if_present: false,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });

    let records = append_via_autocommit(&[put_scalar, field_set]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let live = super::merge_field_updates(
        "players",
        b"p2",
        Some(b"42"),
        &[("hp".to_string(), json_field_bytes(serde_json::json!(1)))],
        &[],
        false,
        &nodedb_crs::CrsContext::builtin_only(),
    );
    assert!(
        matches!(
            live,
            Err(crate::bridge::envelope::ErrorCode::TypeMismatch { .. })
        ),
        "a field set over a bare-value body must be a type mismatch live"
    );
    assert_eq!(
        get_value(&h.core, "players", b"p2"),
        Some(b"42".to_vec()),
        "replay must skip the refused field set and leave the bare value in place"
    );
}

#[test]
fn kv_field_set_surrogate_survives_replay() {
    let field_set = PhysicalPlan::Kv(KvOp::FieldSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "players"),
        key: b"p3".to_vec(),
        updates: vec![("hp".to_string(), json_field_bytes(serde_json::json!(7)))],
        surrogate: Surrogate::new(99),
        if_present: false,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        returning: None,
        rls_filters: Vec::new(),
    });

    let records = append_via_autocommit(&[field_set]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let now_ms = crate::engine::kv::current_ms();
    let (_, surrogate) = h
        .core
        .kv_engine
        .get_with_surrogate(DatabaseId::DEFAULT.as_u64(), TID, "players", b"p3", now_ms)
        .expect("surrogate recorded for replayed key");
    assert_eq!(
        surrogate,
        Surrogate::new(99),
        "the surrogate carried in the WAL record must survive replay, not Surrogate::ZERO"
    );
}

#[test]
fn kv_field_set_replay_preserves_live_ttl_and_does_not_resurrect_expired_row() {
    // Mutation that turns this test red: `wal_replay/kv.rs` reading
    // recovery-time `current_ms()` instead of the record's `system_ordinal`
    // sees `p_exp` expired during replay, so `if_present: false` (HSET)
    // recreates `p_exp` with no TTL instead of keeping `expire_at_ms = 15_000`.
    use crate::control::server::wal_dispatch_kv::encode::{encode_kv_field_set, encode_kv_put};

    let t_put_ms: i64 = 10_000;
    let expire_at_ms: u64 = 15_000;
    let t_hset_ms: i64 = 12_000;
    let ord_put = t_put_ms * nodedb_types::NANOS_PER_MS;
    let ord_hset = t_hset_ms * nodedb_types::NANOS_PER_MS;

    let seed =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "hp": 10 })).expect("encode seed doc");
    let put_rec = encode_kv_put(
        "players",
        b"p_exp",
        &seed,
        5_000,
        Some(expire_at_ms),
        1,
        &[],
    )
    .expect("encode put");
    let hset_rec = encode_kv_field_set(
        "players",
        b"p_exp",
        &[("mana".to_string(), json_field_bytes(serde_json::json!(5)))],
        1,
        false,
        &[],
    )
    .expect("encode field_set");

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    for (ord, payload) in [(ord_put, put_rec), (ord_hset, hset_rec)] {
        wal.appender(crate::wal::manager::NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .with_system_ordinal(Some(ord))
            .append_put(
                TenantId::new(TID),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                &payload,
            )
            .expect("append stamped record");
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    // At recovery wall-clock time (past 15_000 ms), `p_exp` must remain
    // expired rather than being resurrected as a persistent row.
    let now_ms = crate::engine::kv::current_ms();
    assert!(
        h.core
            .kv_engine
            .get(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                "players",
                b"p_exp",
                now_ms
            )
            .is_none(),
        "HSET replay must keep the original expiry and not resurrect an expired row"
    );
    let meta = h
        .core
        .kv_engine
        .get_ttl_meta(DatabaseId::DEFAULT.as_u64(), TID, "players", b"p_exp")
        .expect("meta");
    assert_eq!(meta.expire_at_ms, expire_at_ms);
}
