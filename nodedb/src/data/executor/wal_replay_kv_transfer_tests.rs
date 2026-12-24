use std::sync::Arc;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::{KvOp, TransferAmount};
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

fn kv_doc(field: &str, value: f64) -> Vec<u8> {
    nodedb_types::json_to_msgpack(&serde_json::json!({ field: value })).expect("encode doc")
}

/// Append each plan through the **production autocommit WAL path**
/// (`wal_append_if_write`), asserting every write plan produced a durable
/// record (`Some(lsn)`) before reading the records back. This is the exact
/// assertion that fails on the pre-fix code, where `Transfer` /
/// `TransferItem` hit the read-only catch-all arm in
/// `wal_dispatch_kv::wal_append_kv_op` and no record was ever written.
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
            "kv Transfer/TransferItem autocommit writes must produce a durable WAL record"
        );
    }
    wal.sync().expect("wal sync");
    wal.replay().expect("wal replay read")
}

#[test]
fn kv_transfer_survives_wal_replay_from_empty() {
    let put_alice = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        key: b"alice".to_vec(),
        value: kv_doc("balance", 100.0),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let put_bob = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        key: b"bob".to_vec(),
        value: kv_doc("balance", 10.0),
        ttl_ms: 0,
        surrogate: Surrogate::new(2),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let transfer = PhysicalPlan::Kv(KvOp::Transfer {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        source_key: b"alice".to_vec(),
        dest_key: b"bob".to_vec(),
        field: "balance".into(),
        amount: TransferAmount::Float(30.0),
        debit_surrogate: Surrogate::new(1),
        credit_surrogate: Surrogate::new(2),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    // The `wal_append_kv_op` assertion the pre-fix code fails: `Transfer`
    // must yield `Some(lsn)`, not `None`.
    let records = append_via_autocommit(&[put_alice, put_bob, transfer]);

    // Replay into a fresh-from-empty KV engine (no checkpoint), exactly
    // how the KV engine recovers after a crash.
    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let now_ms = crate::engine::kv::current_ms();
    let alice = h
        .core
        .kv_engine
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "accounts",
            b"alice",
            now_ms,
        )
        .expect("alice survives replay");
    let bob = h
        .core
        .kv_engine
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "accounts",
            b"bob",
            now_ms,
        )
        .expect("bob survives replay");

    assert_eq!(
        super::super::handlers::kv::transfer_compute::extract_numeric_field(&alice, "balance"),
        Some(70.0),
        "source balance must reflect the replayed transfer, not just the pre-transfer put"
    );
    assert_eq!(
        super::super::handlers::kv::transfer_compute::extract_numeric_field(&bob, "balance"),
        Some(40.0),
        "dest balance must reflect the replayed transfer"
    );
}

#[test]
fn kv_transfer_item_survives_wal_replay_from_empty() {
    let put_item = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
        key: b"sword_1".to_vec(),
        value: kv_doc("power", 5.0),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let transfer_item = PhysicalPlan::Kv(KvOp::TransferItem {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
        dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "trades"),
        item_key: b"sword_1".to_vec(),
        dest_key: b"sword_1_moved".to_vec(),
        surrogate: Surrogate::new(7),
        source_rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        dest_rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[put_item, transfer_item]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let now_ms = crate::engine::kv::current_ms();
    assert!(
        h.core
            .kv_engine
            .get(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                "inventory",
                b"sword_1",
                now_ms
            )
            .is_none(),
        "item must be gone from the source collection after replay"
    );
    assert!(
        h.core
            .kv_engine
            .get(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                "trades",
                b"sword_1_moved",
                now_ms
            )
            .is_some(),
        "item must be present in the destination collection after replay"
    );
}

#[test]
fn kv_transfer_replay_judges_expiry_at_write_instant_so_credit_survives_after_source_expires() {
    // Mutation that turns this test red: judging expiry in `wal_replay/kv.rs`
    // with recovery-time `current_ms()` instead of the record's `system_ordinal`
    // instant sees `alice` expired during replay and drops `bob`'s +30 credit.
    use crate::control::server::wal_dispatch_kv::encode::{
        KvTransferFields, encode_kv_put, encode_kv_transfer,
    };

    let t_put_ms: i64 = 10_000;
    let expire_at_ms: u64 = 15_000;
    let t_transfer_ms: i64 = 12_000;
    let ord_put = t_put_ms * nodedb_types::NANOS_PER_MS;
    let ord_transfer = t_transfer_ms * nodedb_types::NANOS_PER_MS;

    let put_alice = encode_kv_put(
        "accounts",
        b"alice",
        &kv_doc("balance", 100.0),
        5_000,
        Some(expire_at_ms),
        1,
        &[],
    )
    .expect("encode put alice");
    let put_bob = encode_kv_put(
        "accounts",
        b"bob",
        &kv_doc("balance", 10.0),
        0,
        None,
        2,
        &[],
    )
    .expect("encode put bob");
    let transfer = encode_kv_transfer(KvTransferFields {
        collection: "accounts",
        source_key: b"alice",
        dest_key: b"bob",
        field: "balance",
        amount: TransferAmount::Float(30.0),
        debit_surrogate: 1,
        credit_surrogate: 2,
        declared: &[],
    })
    .expect("encode transfer");

    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    for (ord, payload) in [
        (ord_put, put_alice),
        (ord_put + 1, put_bob),
        (ord_transfer, transfer),
    ] {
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

    // At recovery wall-clock time (far past 15_000 ms), `alice` is expired
    // while `bob` MUST carry the +30 credit that ran at t = 12_000 ms.
    let now_ms = crate::engine::kv::current_ms();
    assert!(
        h.core
            .kv_engine
            .get(
                DatabaseId::DEFAULT.as_u64(),
                TID,
                "accounts",
                b"alice",
                now_ms,
            )
            .is_none(),
        "alice must be expired at recovery wall-clock time"
    );
    let bob = h
        .core
        .kv_engine
        .get(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "accounts",
            b"bob",
            now_ms,
        )
        .expect("bob survives replay with credit");
    assert_eq!(
        super::super::handlers::kv::transfer_compute::extract_numeric_field(&bob, "balance"),
        Some(40.0),
        "bob must retain the +30 credit transferred while alice was live"
    );
}

#[test]
fn kv_transfer_item_replay_carries_source_ttl_onto_new_destination() {
    // Mutation that turns this test red: `replay_kv_transfer_item` writing
    // `dest_key` with `kv.put(..., ttl_ms: 0)` instead of carrying source's
    // live expiry leaves `sword_1_moved` persistent (`has_ttl == false`).
    let put_item = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
        key: b"sword_1".to_vec(),
        value: kv_doc("power", 5.0),
        ttl_ms: 600_000,
        surrogate: Surrogate::new(1),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    let transfer_item = PhysicalPlan::Kv(KvOp::TransferItem {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
        dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "trades"),
        item_key: b"sword_1".to_vec(),
        dest_key: b"sword_1_moved".to_vec(),
        surrogate: Surrogate::new(7),
        source_rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        dest_rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });

    let records = append_via_autocommit(&[put_item, transfer_item]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    let meta = h
        .core
        .kv_engine
        .get_ttl_meta(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            "trades",
            b"sword_1_moved",
        )
        .expect("moved item meta");
    assert!(
        meta.has_ttl,
        "TRANSFER_ITEM must carry the moved item's TTL to the destination on replay"
    );
}

#[test]
fn kv_transfer_item_replay_gives_the_destination_the_source_expiry() {
    let did = DatabaseId::DEFAULT.as_u64();
    let later = crate::engine::kv::current_ms() + 600_000;
    let transfer_item = PhysicalPlan::Kv(KvOp::TransferItem {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
        dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "trades"),
        item_key: b"sword_1".to_vec(),
        dest_key: b"sword_1_moved".to_vec(),
        surrogate: Surrogate::new(7),
        source_rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
        dest_rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });
    let records = append_via_autocommit(&[transfer_item]);

    let mut h = make_core();
    h.core
        .kv_engine
        .put_with_absolute_expiry(
            crate::engine::kv::KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: "inventory",
                key: b"sword_1",
                value: &kv_doc("power", 5.0),
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: Surrogate::new(1),
            },
            later,
        )
        .expect("seed item");
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    assert_eq!(
        h.core
            .kv_engine
            .stored_expiry_ms(did, TID, "trades", b"sword_1_moved"),
        later
    );
}

#[test]
fn kv_transfer_replay_keeps_each_rows_expiry() {
    let put = |key: &[u8], surrogate: u32| {
        PhysicalPlan::Kv(KvOp::Put {
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
            key: key.to_vec(),
            value: kv_doc("balance", 100.0),
            ttl_ms: 3_600_000,
            surrogate: Surrogate::new(surrogate),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        })
    };
    let transfer = PhysicalPlan::Kv(KvOp::Transfer {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        source_key: b"alice".to_vec(),
        dest_key: b"bob".to_vec(),
        field: "balance".into(),
        amount: TransferAmount::Float(30.0),
        debit_surrogate: Surrogate::new(1),
        credit_surrogate: Surrogate::new(2),
        rls_write_check: RlsWriteCheck::already_decided_elsewhere(),
    });
    let records = append_via_autocommit(&[put(b"alice", 1), put(b"bob", 2), transfer]);

    let mut h = make_core();
    h.core.replay_kv_wal(&records, 1, &TombstoneSet::new());

    for key in [b"alice".as_slice(), b"bob"] {
        let expiry =
            h.core
                .kv_engine
                .stored_expiry_ms(DatabaseId::DEFAULT.as_u64(), TID, "accounts", key);
        assert_ne!(
            expiry, 0,
            "replayed transfer must keep the expiry of {key:?}"
        );
    }
}
