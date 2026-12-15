use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::control::server::wal_dispatch_kv::encode::{KvIncrRecord, encode_kv_incr};
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{KvCounterShape, KvOp, KvTtlMode};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};
use nodedb_wal::TombstoneSet;

use super::CoreLoop;

const TID: u64 = 1;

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
            "kv incr autocommit writes must produce a durable WAL record"
        );
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

fn get_i64(core: &CoreLoop, collection: &str, key: &[u8]) -> i64 {
    let now_ms = crate::engine::kv::current_ms();
    let bytes = core
        .kv_engine
        .get(DatabaseId::DEFAULT.as_u64(), TID, collection, key, now_ms)
        .expect("value present");
    std::str::from_utf8(&bytes)
        .expect("a raw counter is UTF-8 text")
        .parse::<i64>()
        .expect("a raw counter is decimal text")
}

fn ttl_ms(core: &CoreLoop, collection: &str, key: &[u8]) -> Option<i64> {
    core.kv_engine
        .get_ttl_ms(DatabaseId::DEFAULT.as_u64(), TID, collection, key, 0)
}

#[test]
fn kv_incr_survives_wal_replay_from_empty() {
    let put_p = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"hits".to_vec(),
        value: b"5".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let incr = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"hits".to_vec(),
        delta: 3,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });

    let records = append_via_autocommit(&[put_p, incr]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_i64(&h.core, "counters", b"hits"),
        8,
        "incr must replay against the seeded put, not be dropped (pre-fix value: 5)"
    );
}

#[test]
fn kv_incr_replayed_twice_does_not_double_count() {
    let put_p = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"hits".to_vec(),
        value: b"5".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let incr1 = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"hits".to_vec(),
        delta: 3,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });
    let incr2 = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"hits".to_vec(),
        delta: 3,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });

    let records = append_via_autocommit(&[put_p, incr1, incr2]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_i64(&h.core, "counters", b"hits"),
        11,
        "each incr record must apply exactly once (5 + 3 + 3 = 11, not 14 or 8)"
    );
}

#[test]
fn kv_incr_with_zero_ttl_preserves_existing_expiry() {
    let put_p = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"temp".to_vec(),
        value: b"5".to_vec(),
        ttl_ms: 60_000,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let incr = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"temp".to_vec(),
        delta: 3,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });

    let records = append_via_autocommit(&[put_p, incr]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(get_i64(&h.core, "counters", b"temp"), 8);
    let ttl = ttl_ms(&h.core, "counters", b"temp");
    assert!(
        ttl.is_some() && ttl.unwrap() > 0,
        "incr with ttl_ms == 0 must preserve the expiry set by the seeding put, not clear it"
    );
}

#[test]
fn kv_incr_replay_installs_recorded_absolute_expiry_not_replay_time_clock() {
    // Encode a record whose absolute instant is 1000 with ttl_ms = 5000:
    // a drifting implementation that recomputed `current_ms() + ttl_ms`
    // at replay time would install a value far larger than 6000, since
    // real wall-clock time is vastly greater than 1000.
    let put_seed = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"daily".to_vec(),
        value: b"0".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let entry = encode_kv_incr(KvIncrRecord {
        collection: "counters",
        key: b"daily",
        delta: 1,
        ttl_ms: 5_000,
        surrogate: 1,
        shape: &KvCounterShape::Raw,
        expire_at_ms: Some(6_000),
        declared: &[],
        ttl_mode: KvTtlMode::Reset,
    })
    .expect("encode kv_incr with absolute expiry");

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &put_seed,
    )
    .expect("wal append seed put");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &entry,
        )
        .expect("append raw kv_incr record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        ttl_ms(&h.core, "counters", b"daily"),
        Some(6_000),
        "replay must install the recorded absolute expiry verbatim (expire_at_ms - \
         now_ms(0) == 6000), not recompute now_ms + ttl_ms at replay time"
    );
}

#[test]
fn kv_incr_over_non_numeric_value_replays_as_noop() {
    let put_str = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"str".to_vec(),
        value: b"hello".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let incr = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"str".to_vec(),
        delta: 1,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });

    let records = append_via_autocommit(&[put_str, incr]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let bytes = crate::engine::kv::current_ms();
    let value = h
        .core
        .kv_engine
        .get(DatabaseId::DEFAULT.as_u64(), TID, "counters", b"str", bytes)
        .expect("str survives replay");
    assert_eq!(
        value,
        b"hello".to_vec(),
        "incr over a non-numeric value must replay to a no-op, value unchanged"
    );
}

#[test]
fn kv_incr_on_an_absent_key_replays_the_typed_row_it_created() {
    let mut template_row = std::collections::HashMap::new();
    template_row.insert(
        "status".to_string(),
        nodedb_types::Value::String("new".into()),
    );
    let template = nodedb_types::value_to_msgpack(&nodedb_types::Value::Object(template_row))
        .expect("encode template");
    let incr = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"fresh".to_vec(),
        delta: 5,
        ttl_ms: 0,
        ttl_mode: KvTtlMode::Preserve,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Typed {
            column: Some("n".into()),
            template,
        },
    });

    let records = append_via_autocommit(&[incr]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let now_ms = crate::engine::kv::current_ms();
    let bytes = h
        .core
        .kv_engine
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "counters",
            b"fresh",
            now_ms,
        )
        .expect("the fresh row survives replay");
    let nodedb_types::Value::Object(row) =
        nodedb_types::value_from_msgpack(&bytes).expect("decode row")
    else {
        panic!("replay must recreate a typed row");
    };
    assert_eq!(row.get("n"), Some(&nodedb_types::Value::Integer(5)));
    assert_eq!(
        row.get("status"),
        Some(&nodedb_types::Value::String("new".into()))
    );
}

#[test]
fn production_wal_append_records_the_resolved_expiry_for_ttl_bearing_incr() {
    let observed_now_ms = crate::engine::kv::current_ms();

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");

    let plan = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "counters"),
        key: b"daily".to_vec(),
        delta: 1,
        ttl_ms: 86_400_000,
        ttl_mode: KvTtlMode::Reset,
        surrogate: Surrogate::new(7),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append incr");
    assert!(outcome.lsn.is_some());
    let resolved = outcome
        .resolved_now_ms
        .expect("TTL-bearing Incr must always resolve a TTL instant");
    assert!(resolved >= observed_now_ms);

    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");
    let record = records
        .iter()
        .find(|r| r.header.tenant_id == TID)
        .expect("incr record present");

    let (
        disc,
        _collection,
        _key,
        _delta,
        ttl_ms_field,
        _surrogate,
        _shape,
        expire_at_ms,
        _,
        ttl_mode,
    ) = zerompk::from_msgpack::<super::KvIncrRecord<'_>>(&record.payload).expect("kv_incr record");
    assert_eq!(disc, "kv_incr");
    assert_eq!(ttl_ms_field, 86_400_000);
    assert_eq!(ttl_mode, KvTtlMode::Reset);
    assert_eq!(
        expire_at_ms,
        Some(resolved + 86_400_000),
        "the emitted record must carry the same instant wal_append_if_write resolved"
    );
}
