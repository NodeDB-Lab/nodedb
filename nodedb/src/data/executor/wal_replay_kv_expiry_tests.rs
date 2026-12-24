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
/// durable record before reading the records back. This is the
/// load-bearing assertion that fails on the pre-fix code path where
/// `kv_expire` / `kv_persist` were written but never decoded by replay.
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
            "kv expire/persist autocommit writes must produce a durable WAL record"
        );
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

fn ttl_ms(core: &CoreLoop, collection: &str, key: &[u8]) -> Option<i64> {
    core.kv_engine
        .get_ttl_ms(DatabaseId::DEFAULT.as_u64(), TID, collection, key, 0)
}

#[test]
fn kv_expire_replay_installs_recorded_absolute_expiry_not_replay_time_clock() {
    // Encode a record whose absolute instant is 1000 with ttl_ms = 5000:
    // a drifting implementation that recomputed `current_ms() + ttl_ms`
    // at replay time would install a value far larger than 6000, since
    // real wall-clock time is vastly greater than 1000.
    let put_seed = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"tok1".to_vec(),
        value: b"payload".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let entry = crate::control::server::wal_dispatch_kv::encode::encode_kv_expire(
        "sessions", b"tok1", 5_000, 6_000,
    )
    .expect("encode kv_expire with absolute expiry");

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
        .expect("append raw kv_expire record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        ttl_ms(&h.core, "sessions", b"tok1"),
        Some(6_000),
        "replay must install the recorded absolute expiry verbatim (expire_at_ms - \
         now_ms(0) == 6000), not recompute now_ms + ttl_ms at replay time"
    );
}

#[test]
fn production_wal_append_emits_absolute_instant_for_expire() {
    let observed_now_ms = crate::engine::kv::current_ms();

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let put_seed = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"tok2".to_vec(),
        value: b"payload".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &put_seed,
    )
    .expect("wal append seed put");

    let plan = PhysicalPlan::Kv(KvOp::Expire {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"tok2".to_vec(),
        ttl_ms: 5_000,
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append expire");
    assert!(outcome.lsn.is_some());
    let resolved = outcome
        .resolved_now_ms
        .expect("Expire must always resolve a TTL instant");
    assert!(resolved >= observed_now_ms);

    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");
    let expire_record = records
        .iter()
        .rev()
        .find(|r| r.header.tenant_id == TID)
        .expect("expire record present");
    let (disc, _collection, _key, ttl_ms_field, expire_at_ms) =
        zerompk::from_msgpack::<(&str, String, Vec<u8>, u64, u64)>(&expire_record.payload)
            .expect("five-element kv_expire shape");
    assert_eq!(disc, "kv_expire");
    assert_eq!(ttl_ms_field, 5_000);
    assert_eq!(
        expire_at_ms,
        resolved + 5_000,
        "the emitted record must carry the same instant wal_append_if_write resolved"
    );

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        ttl_ms(&h.core, "sessions", b"tok2"),
        Some(expire_at_ms as i64),
        "replay (now_ms = 0) must install exactly the recorded absolute expire_at_ms"
    );
}

#[test]
fn kv_persist_replay_clears_ttl_set_by_a_prior_put() {
    // Pre-fix, the Persist record was decoded by nothing and dropped
    // silently: the key would still carry its TTL after replay. This
    // assertion is what bites on that code path.
    let put_p = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"tok3".to_vec(),
        value: b"payload".to_vec(),
        ttl_ms: 60_000,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let persist_p = PhysicalPlan::Kv(KvOp::Persist {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "sessions"),
        key: b"tok3".to_vec(),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[put_p, persist_p]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        ttl_ms(&h.core, "sessions", b"tok3"),
        Some(-1),
        "kv_persist replay must clear the TTL a prior Put installed"
    );
}

#[test]
fn kv_expire_against_absent_key_replays_as_a_no_op() {
    let entry = crate::control::server::wal_dispatch_kv::encode::encode_kv_expire(
        "sessions", b"ghost", 5_000, 6_000,
    )
    .expect("encode kv_expire with absolute expiry");

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    wal.appender(crate::wal::manager::NO_APPLY_KEY)
        .with_event_source(crate::event::EventSource::User)
        .append_put(
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            &entry,
        )
        .expect("append raw kv_expire record");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    // Must not panic.
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        ttl_ms(&h.core, "sessions", b"ghost"),
        None,
        "expiring an absent key must not fabricate a phantom key"
    );
}

/// Put instant and TTL of the row the stamped records change.
const PUT_MS: u64 = 1_000_000;
const PUT_TTL_MS: u64 = 500;

/// Append each payload as an autocommit record stamped with the system
/// ordinal of `stamp_ms`.
fn stamped_records(entries: &[(Vec<u8>, u64)]) -> Vec<nodedb_wal::WalRecord> {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    for (entry, stamp_ms) in entries {
        wal.appender(crate::wal::manager::NO_APPLY_KEY)
            .with_event_source(crate::event::EventSource::User)
            .with_system_ordinal(Some(*stamp_ms as i64 * nodedb_types::NANOS_PER_MS))
            .append_put(
                TenantId::new(TID),
                VShardId::new(0),
                DatabaseId::DEFAULT,
                entry,
            )
            .expect("append stamped record");
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

/// The stored expiry of the row after `record` replays over it.
fn expiry_after(record: (Vec<u8>, u64)) -> Option<(bool, u64)> {
    let mut h = make_core();
    let did = DatabaseId::DEFAULT.as_u64();
    h.core
        .kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: did,
            tenant_id: TID,
            collection: "sessions",
            key: b"tok",
            value: b"v",
            ttl_ms: PUT_TTL_MS,
            now_ms: PUT_MS,
            surrogate: Surrogate::new(1),
        })
        .expect("seed row");
    h.core
        .replay_kv_wal(&stamped_records(&[record]), 1, &TombstoneSet::new());
    h.core
        .kv_engine
        .get_ttl_meta(did, TID, "sessions", b"tok")
        .map(|meta| (meta.has_ttl, meta.expire_at_ms))
}

#[test]
fn replay_refuses_a_persist_of_a_row_expired_at_the_record_instant() {
    let persist =
        crate::control::server::wal_dispatch_kv::encode::encode_kv_persist("sessions", b"tok")
            .expect("encode kv_persist");

    assert_eq!(
        expiry_after((persist.clone(), PUT_MS + 1_000)),
        Some((true, PUT_MS + PUT_TTL_MS))
    );
    assert!(!matches!(
        expiry_after((persist, PUT_MS + 100)),
        Some((true, _))
    ));
}

#[test]
fn replay_refuses_an_expire_of_a_row_expired_at_the_write_instant() {
    let expire = |written_ms: u64| {
        crate::control::server::wal_dispatch_kv::encode::encode_kv_expire(
            "sessions",
            b"tok",
            60_000,
            written_ms + 60_000,
        )
        .expect("encode kv_expire")
    };

    assert_eq!(
        expiry_after((expire(PUT_MS + 1_000), PUT_MS + 1_000)),
        Some((true, PUT_MS + PUT_TTL_MS))
    );
    // Live at the write instant, although the record is stamped after the
    // old expiry.
    assert_eq!(
        expiry_after((expire(PUT_MS + 100), PUT_MS + 1_000)),
        Some((true, PUT_MS + 100 + 60_000))
    );
}
