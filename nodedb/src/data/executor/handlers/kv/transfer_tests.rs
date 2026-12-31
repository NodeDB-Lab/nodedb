use nodedb_physical::physical_plan::{KvOp, KvResolvedMutation};
use nodedb_types::{QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::core_loop::newest_ordinals::SliceKey;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::kv::current_ms;
use crate::types::{DatabaseId, TenantId, VShardId};

fn task(tid: u64) -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(tid),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        PhysicalPlan::Kv(KvOp::Get {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
            key: b"k".to_vec(),
            rls_filters: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        None,
    )
}

#[test]
fn transfer_item_and_resolved_write_propagate_kv_identity_conflict() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    core.kv_engine
        .put(crate::engine::kv::KvPutParams {
            database_id: 0,
            tenant_id: 2,
            collection: "inventory",
            key: b"sword",
            value: b"steel",
            ttl_ms: 0,
            now_ms: current_ms(),
            surrogate: Surrogate::new(5),
        })
        .expect("seed source");
    core.kv_engine
        .seed_conflicting_identity_for_test(0, 2, "dest_coll", 0, 1, "held");

    let t = task(2);
    let check = RlsWriteCheck::already_decided_elsewhere();
    let move_resp = core.execute_kv_transfer_item(
        &t,
        TransferItemParams {
            did: 0,
            tid: 2,
            source_collection: "inventory",
            dest_collection: "dest_coll",
            item_key: b"sword",
            dest_key: b"sword_dst",
            surrogate: Surrogate::new(6),
            source_rls_write_check: &check,
            dest_rls_write_check: &check,
            declared: &[],
        },
    );
    assert_eq!(move_resp.status, Status::Error);
    assert!(matches!(
        move_resp.error_code.as_deref(),
        Some(ErrorCode::Internal { detail })
            if detail.contains("dest_coll") && detail.contains("already held")
    ));
    // Source item must remain intact when destination identity conflicts.
    assert_eq!(
        core.kv_engine
            .get(0, 2, "inventory", b"sword", current_ms()),
        Some(b"steel".to_vec())
    );

    let resolved_resp = core.execute_kv_resolved_write(
        &t,
        0,
        2,
        &[
            KvResolvedMutation::Delete {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "inventory"),
                key: b"sword".to_vec(),
                precondition: Some(b"steel".to_vec()),
                expected_expire_at_ms: None,
            },
            KvResolvedMutation::Put {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dest_coll"),
                key: b"sword_dst".to_vec(),
                value: b"steel".to_vec(),
                ttl_ms: 0,
                expire_at_ms: 0,
                surrogate: Surrogate::new(6),
                precondition: None,
                expected_expire_at_ms: None,
            },
        ],
        &[],
        &check,
    );
    assert_eq!(resolved_resp.status, Status::Error);
    assert!(matches!(
        resolved_resp.error_code.as_deref(),
        Some(ErrorCode::Internal { .. })
    ));
    assert_eq!(
        core.kv_engine
            .get(0, 2, "inventory", b"sword", current_ms()),
        Some(b"steel".to_vec())
    );
}

#[test]
fn transfer_item_refuses_to_replace_a_row_the_destination_policy_protects() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let owned_by = |owner: &str| {
        nodedb_types::json_to_msgpack(&serde_json::json!({ "owner": owner })).expect("encode row")
    };
    let bob_only = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![crate::bridge::scan_filter::ScanFilter {
            field: "owner".into(),
            op: crate::bridge::scan_filter::FilterOp::Eq,
            value: nodedb_types::Value::String("bob".into()),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode rls filter"),
    );
    for (collection, key, owner, surrogate) in [
        ("inventory", b"sword".as_slice(), "bob", 5),
        ("dest_coll", b"held".as_slice(), "alice", 6),
    ] {
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: 0,
                tenant_id: 2,
                collection,
                key,
                value: &owned_by(owner),
                ttl_ms: 0,
                now_ms: current_ms(),
                surrogate: Surrogate::new(surrogate),
            })
            .expect("seed");
    }

    let resp = core.execute_kv_transfer_item(
        &task(2),
        TransferItemParams {
            did: 0,
            tid: 2,
            source_collection: "inventory",
            dest_collection: "dest_coll",
            item_key: b"sword",
            dest_key: b"held",
            surrogate: Surrogate::new(6),
            source_rls_write_check: &bob_only,
            dest_rls_write_check: &bob_only,
            declared: &[],
        },
    );
    assert_eq!(resp.status, Status::Error);
    assert_eq!(
        core.kv_engine.get(0, 2, "dest_coll", b"held", current_ms()),
        Some(owned_by("alice"))
    );
    assert_eq!(
        core.kv_engine
            .get(0, 2, "inventory", b"sword", current_ms()),
        Some(owned_by("bob"))
    );
}

/// Seed a row of tenant 2 that expires at `expire_at_ms`, `0` for never.
fn seed_expiring(core: &mut CoreLoop, collection: &str, key: &[u8], expire_at_ms: u64) {
    core.kv_engine
        .put_with_absolute_expiry(
            crate::engine::kv::KvPutParams {
                database_id: 0,
                tenant_id: 2,
                collection,
                key,
                value: b"item",
                ttl_ms: 0,
                now_ms: 1_000,
                surrogate: crate::engine::kv::test_support::row_surrogate(key),
            },
            expire_at_ms,
        )
        .expect("seed");
}

fn move_item(core: &mut CoreLoop, task: &ExecutionTask, item_key: &[u8], dest_key: &[u8]) {
    let resp = core.execute_kv_transfer_item(
        task,
        TransferItemParams {
            did: 0,
            tid: 2,
            source_collection: "inventory",
            dest_collection: "dest_coll",
            item_key,
            dest_key,
            surrogate: crate::engine::kv::test_support::row_surrogate(dest_key),
            source_rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            dest_rls_write_check: &RlsWriteCheck::NoPolicyApplies,
            declared: &[],
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
}

#[test]
fn transfer_item_gives_the_destination_the_source_expiry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let later = current_ms() + 600_000;
    seed_expiring(&mut core, "inventory", b"timed", later);
    seed_expiring(&mut core, "inventory", b"permanent", 0);
    seed_expiring(&mut core, "dest_coll", b"over_timed", later);

    move_item(&mut core, &task(2), b"timed", b"moved");
    move_item(&mut core, &task(2), b"permanent", b"over_timed");

    let expiry = |key: &[u8]| core.kv_engine.stored_expiry_ms(0, 2, "dest_coll", key);
    assert_eq!(expiry(b"moved"), later);
    assert_eq!(expiry(b"over_timed"), 0);
}

/// A replica applies the move at the instant the replicated entry carries,
/// and installs the source's stored instant, whatever its own clock says.
#[test]
fn a_replicated_transfer_item_installs_the_stored_instant() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_expiring(&mut core, "inventory", b"timed", 5_000);
    let mut replica_task = task(2);
    replica_task.resolved_now_ms = Some(4_000);

    move_item(&mut core, &replica_task, b"timed", b"moved");

    assert_eq!(
        core.kv_engine.stored_expiry_ms(0, 2, "dest_coll", b"moved"),
        5_000
    );
}

#[test]
fn transfer_keeps_each_rows_expiry_and_gives_a_new_row_none() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "bal": 100.0 })).expect("body");
    let source_at = current_ms() + 3_600_000;
    let dest_at = source_at + 1_000;
    for (key, expire_at_ms) in [(b"a".as_slice(), source_at), (b"b", dest_at)] {
        core.kv_engine
            .put_with_absolute_expiry(
                crate::engine::kv::KvPutParams {
                    database_id: 0,
                    tenant_id: 2,
                    collection: "wallets",
                    key,
                    value: &body,
                    ttl_ms: 0,
                    now_ms: current_ms(),
                    surrogate: crate::engine::kv::test_support::row_surrogate(key),
                },
                expire_at_ms,
            )
            .expect("seed");
    }

    let check = RlsWriteCheck::NoPolicyApplies;
    for dest_key in [b"b".as_slice(), b"fresh"] {
        let resp = core.execute_kv_transfer(
            &task(2),
            TransferParams {
                did: 0,
                tid: 2,
                collection: "wallets",
                source_key: b"a",
                dest_key,
                field: "bal",
                amount: nodedb_physical::physical_plan::TransferAmount::Float(10.0),
                debit_surrogate: crate::engine::kv::test_support::row_surrogate(b"a"),
                credit_surrogate: crate::engine::kv::test_support::row_surrogate(dest_key),
                rls_write_check: &check,
                declared: &[],
            },
        );
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }

    for (key, expected) in [(b"a".as_slice(), source_at), (b"b", dest_at), (b"fresh", 0)] {
        assert_eq!(
            core.kv_engine.stored_expiry_ms(0, 2, "wallets", key),
            expected,
            "expiry of {key:?}"
        );
    }
}

fn ordered_task(lsn: u64) -> ExecutionTask {
    ExecutionTask::with_wal_lsn(task(2).request, Some(crate::types::Lsn::new(lsn)))
}

/// Cache that `collection` holds no version, so a note is visible as a raise.
fn know_empty(core: &mut CoreLoop, collection: &str) -> SliceKey {
    let slice = SliceKey {
        vshard: collection_vshard(DatabaseId::DEFAULT, collection).expect("vshard"),
        db: DatabaseId::DEFAULT,
        tenant: TenantId::new(2),
        collection: collection.into(),
    };
    core.newest_ordinals.set_slice(slice.clone(), None);
    slice
}

/// A committed move is noted in both collections, so a transaction that read
/// either one sees the change at its commit.
#[test]
fn a_transfer_item_notes_its_write_in_both_collections() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    // The stored row is older than the move, as it is in a running server.
    let scope = core.kv_engine.open_write_scope(Some(10));
    seed_expiring(&mut core, "inventory", b"sword", 0);
    core.kv_engine.close_write_scope(scope);
    let slices = ["inventory", "dest_coll"].map(|name| know_empty(&mut core, name));

    let scope = core.kv_engine.open_write_scope(Some(70));
    move_item(&mut core, &ordered_task(9), b"sword", b"moved");
    core.kv_engine.close_write_scope(scope);

    for slice in &slices {
        assert_eq!(
            core.newest_ordinals.slice(slice),
            Some(Some(70)),
            "{}",
            slice.collection
        );
    }
    assert_eq!(core.watermark, crate::types::Lsn::new(9));
}

#[test]
fn a_transfer_notes_its_write_and_refuses_a_foreign_collection() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({ "bal": 100.0 })).expect("body");
    // The stored rows are older than the transfer, as they are in a running server.
    let scope = core.kv_engine.open_write_scope(Some(10));
    for collection in ["wallets", "db_999/wallets"] {
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: 0,
                tenant_id: 2,
                collection,
                key: b"a",
                value: &body,
                ttl_ms: 0,
                now_ms: current_ms(),
                surrogate: crate::engine::kv::test_support::row_surrogate(b"a"),
            })
            .expect("seed");
    }
    core.kv_engine.close_write_scope(scope);
    let slice = know_empty(&mut core, "wallets");
    let transfer = |core: &mut CoreLoop, collection: &str| {
        core.execute_kv_transfer(
            &ordered_task(9),
            TransferParams {
                did: 0,
                tid: 2,
                collection,
                source_key: b"a",
                dest_key: b"b",
                field: "bal",
                amount: nodedb_physical::physical_plan::TransferAmount::Float(10.0),
                debit_surrogate: crate::engine::kv::test_support::row_surrogate(b"a"),
                credit_surrogate: crate::engine::kv::test_support::row_surrogate(b"b"),
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                declared: &[],
            },
        )
    };

    let refused = transfer(&mut core, "db_999/wallets");
    assert_eq!(refused.status, Status::Error);
    assert_eq!(
        core.kv_engine
            .get(0, 2, "db_999/wallets", b"a", current_ms()),
        Some(body),
        "a refused transfer debits nothing"
    );
    assert_eq!(core.watermark, crate::types::Lsn::ZERO);

    let scope = core.kv_engine.open_write_scope(Some(70));
    let applied = transfer(&mut core, "wallets");
    core.kv_engine.close_write_scope(scope);
    assert_eq!(applied.status, Status::Ok, "{:?}", applied.error_code);
    assert_eq!(core.newest_ordinals.slice(&slice), Some(Some(70)));
    assert_eq!(core.watermark, crate::types::Lsn::new(9));
}

#[test]
fn kv_transfer_denies_failing_preimage_when_both_post_images_pass() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let min_bal_100 = RlsWriteCheck::Predicate(
        zerompk::to_msgpack_vec(&vec![crate::bridge::scan_filter::ScanFilter {
            field: "bal".into(),
            op: crate::bridge::scan_filter::FilterOp::Gte,
            value: nodedb_types::Value::Float(100.0),
            clauses: Vec::new(),
            expr: None,
        }])
        .expect("encode rls filter"),
    );
    let wallet = |bal: f64| {
        nodedb_types::json_to_msgpack(&serde_json::json!({"bal": bal})).expect("encode wallet")
    };
    let (src_body, dst_body) = (wallet(200.0), wallet(80.0));
    for (key, body) in [
        (b"src".as_slice(), &src_body),
        (b"dst".as_slice(), &dst_body),
    ] {
        core.kv_engine
            .put(crate::engine::kv::KvPutParams {
                database_id: 0,
                tenant_id: 2,
                collection: "wallets",
                key,
                value: body,
                ttl_ms: 0,
                now_ms: current_ms(),
                surrogate: crate::engine::kv::test_support::row_surrogate(key),
            })
            .expect("seed wallet");
    }

    let make_params = |amount: f64| TransferParams {
        did: 0,
        tid: 2,
        collection: "wallets",
        source_key: b"src",
        dest_key: b"dst",
        field: "bal",
        amount: nodedb_physical::physical_plan::TransferAmount::Float(amount),
        debit_surrogate: crate::engine::kv::test_support::row_surrogate(b"src"),
        credit_surrogate: crate::engine::kv::test_support::row_surrogate(b"dst"),
        rls_write_check: &min_bal_100,
        declared: &[],
    };

    // Both post-images pass (`175 >= 100`, `105 >= 100`), `dst` pre-image (`80`) fails.
    let refused = core.execute_kv_transfer(&task(2), make_params(25.0));
    assert_eq!(refused.status, Status::Error);
    assert!(matches!(
        refused.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));
    assert_eq!(
        core.kv_engine.get(0, 2, "wallets", b"src", current_ms()),
        Some(src_body)
    );
    assert_eq!(
        core.kv_engine.get(0, 2, "wallets", b"dst", current_ms()),
        Some(dst_body)
    );

    // Error-oracle ordering: amount > balance (`999 > 200`), still auth refusal first.
    let oracle = core.execute_kv_transfer(&task(2), make_params(999.0));
    assert!(matches!(
        oracle.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));

    // Resolve path enforces pre-image before `compute_transfer` too.
    let resolved = core.resolve_kv_transfer(make_params(999.0));
    assert!(matches!(resolved, Err(ErrorCode::RejectedAuthz { .. })));

    // Stage path enforces pre-image before `compute_transfer` too.
    let stage_op = KvOp::Transfer {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "wallets"),
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_key: b"src".to_vec(),
        dest_key: b"dst".to_vec(),
        field: "bal".into(),
        amount: nodedb_physical::physical_plan::TransferAmount::Float(999.0),
        debit_surrogate: crate::engine::kv::test_support::row_surrogate(b"src"),
        credit_surrogate: crate::engine::kv::test_support::row_surrogate(b"dst"),
        rls_write_check: min_bal_100,
    };
    let staged =
        core.execute_stage_kv_transfer(&task(2), 2, crate::types::TxnId::new(1), &stage_op);
    assert!(matches!(
        staged.error_code.as_deref(),
        Some(ErrorCode::RejectedAuthz { .. })
    ));
}
