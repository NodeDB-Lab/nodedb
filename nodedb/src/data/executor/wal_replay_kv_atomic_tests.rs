use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{KvCounterShape, KvOp};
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
/// (`wal_append_if_write`), then read the records back. Unlike the
/// `kv_transfer` unit, `Cas` / `IncrFloat` / `GetSet` already produce a
/// durable record today — the bug here is that replay never decoded
/// them, so the load-bearing assertion is the post-replay value check,
/// not the `lsn.is_some()` check.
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
            "kv atomic writes must produce a durable WAL record"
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

#[test]
fn kv_cas_survives_wal_replay_from_empty() {
    let put_p1 = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "state"),
        key: b"p1".to_vec(),
        value: b"idle".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let cas = PhysicalPlan::Kv(KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "state"),
        key: b"p1".to_vec(),
        expected: b"idle".to_vec(),
        new_value: b"in_match".to_vec(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[put_p1, cas]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "state", b"p1"),
        Some(b"in_match".to_vec()),
        "CAS must replay its swap against the pre-state, not just the put"
    );
}

#[test]
fn kv_cas_mismatch_replays_as_noop() {
    let put_p1 = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "state"),
        key: b"p1".to_vec(),
        value: b"fighting".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    // Live dispatch would have failed this compare (expected "idle" but
    // the seeded value is "fighting"); the WAL record still exists
    // because `wal_append_if_write` appends before dispatch.
    let cas = PhysicalPlan::Kv(KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "state"),
        key: b"p1".to_vec(),
        expected: b"idle".to_vec(),
        new_value: b"in_match".to_vec(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[put_p1, cas]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "state", b"p1"),
        Some(b"fighting".to_vec()),
        "a CAS whose expected value does not match must replay to a no-op, value unchanged"
    );
}

#[test]
fn kv_cas_empty_expected_against_absent_key_replays_as_create() {
    // No prior put: the key is absent when this record replays.
    let cas = PhysicalPlan::Kv(KvOp::Cas {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "state"),
        key: b"player1".to_vec(),
        expected: Vec::new(),
        new_value: b"idle".to_vec(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[cas]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "state", b"player1"),
        Some(b"idle".to_vec()),
        "an empty-expected CAS against an absent key must replay as a create"
    );
}

#[test]
fn kv_incr_float_survives_wal_replay_from_empty() {
    let incr1 = PhysicalPlan::Kv(KvOp::IncrFloat {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "scores"),
        key: b"dmg".to_vec(),
        delta: "3.0".into(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });
    let incr2 = PhysicalPlan::Kv(KvOp::IncrFloat {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "scores"),
        key: b"dmg".to_vec(),
        delta: "1.5".into(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });

    let records = append_via_autocommit(&[incr1, incr2]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "scores", b"dmg"),
        Some(b"4.5".to_vec()),
        "incr_float must replay both increments against the empty-start state"
    );
}

#[test]
fn kv_incr_float_non_numeric_replays_as_noop() {
    let put_str = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "scores"),
        key: b"str".to_vec(),
        value: b"hello".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let incr = PhysicalPlan::Kv(KvOp::IncrFloat {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "scores"),
        key: b"str".to_vec(),
        delta: "1".into(),
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        shape: KvCounterShape::Raw,
    });

    let records = append_via_autocommit(&[put_str, incr]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "scores", b"str"),
        Some(b"hello".to_vec()),
        "incr_float over a non-numeric value must replay to a no-op, value unchanged"
    );
}

#[test]
fn kv_getset_survives_wal_replay_from_empty() {
    let put_tok = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "session"),
        key: b"tok".to_vec(),
        value: b"old-token".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let getset = PhysicalPlan::Kv(KvOp::GetSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "session"),
        key: b"tok".to_vec(),
        new_value: b"new-token".to_vec(),
        surrogate: Surrogate::new(1),
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[put_tok, getset]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "session", b"tok"),
        Some(b"new-token".to_vec()),
        "getset must replay its unconditional write, not just the seeding put"
    );
}

#[test]
fn kv_getset_against_absent_key_replays_as_create() {
    let getset = PhysicalPlan::Kv(KvOp::GetSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "session"),
        key: b"fresh".to_vec(),
        new_value: b"new-token".to_vec(),
        surrogate: Surrogate::new(1),
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[getset]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        get_value(&h.core, "session", b"fresh"),
        Some(b"new-token".to_vec()),
        "getset against an absent key must replay as a create"
    );
}
