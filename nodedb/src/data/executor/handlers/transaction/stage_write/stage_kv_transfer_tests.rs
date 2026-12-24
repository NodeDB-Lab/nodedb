use nodedb_physical::physical_plan::{KvDeclaredColumns, PhysicalPlan, TransferAmount};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Value};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::transaction::overlay::StagedTtl;
use crate::data::executor::handlers::transaction::stage_write::kv_row_identity;
use crate::engine::kv::{KvPutParams, current_ms};
use crate::types::TenantId;

const TID: u64 = 1;

fn map_body(bal: i64) -> Vec<u8> {
    nodedb_types::value_to_msgpack(&Value::Object(std::collections::HashMap::from([(
        "bal".to_string(),
        Value::Integer(bal),
    )])))
    .expect("encode map")
}

#[test]
fn staged_field_set_and_transfers_keep_ttls_and_respect_rollback() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    let now = current_ms();
    core.epoch_system_ms = Some(now as i64);

    for (c, k, v, s) in [
        ("c", b"k_fs".as_slice(), &map_body(10), 1u32),
        ("c", b"k_src", &map_body(100), 2),
        ("c", b"k_dst", &map_body(20), 3),
        ("c", b"k_item_src", &map_body(1), 4),
        ("dest", b"k_item_dst", &map_body(2), 5),
    ] {
        core.kv_engine
            .put(KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection: c,
                key: k,
                value: v,
                ttl_ms: 0,
                now_ms: now,
                surrogate: Surrogate::new(s),
            })
            .expect("seed kv");
    }

    let coll = QualifiedCollection::new(DatabaseId::DEFAULT, "c");
    let dest_coll = QualifiedCollection::new(DatabaseId::DEFAULT, "dest");
    let task = make_default_task();
    let txn_id = TxnId::new(21);

    // Stage Expire on every target first.
    for (c_ref, k) in [
        (&coll, b"k_fs".as_slice()),
        (&coll, b"k_src"),
        (&coll, b"k_dst"),
        (&coll, b"k_item_src"),
        (&dest_coll, b"k_item_dst"),
    ] {
        let exp = KvOp::Expire {
            collection: c_ref.clone(),
            key: k.to_vec(),
            ttl_ms: 60_000,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        };
        assert_eq!(
            core.execute_stage_kv(&task, TID, txn_id, &exp).status,
            Status::Ok
        );
    }

    let sp = core.txn_overlays.get(&txn_id).unwrap().journal_len();
    let write_plans = vec![
        PhysicalPlan::Kv(KvOp::FieldSet {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            key: b"k_fs".to_vec(),
            updates: vec![(
                "bal".to_string(),
                UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(42)).unwrap()),
            )],
            surrogate: Surrogate::new(1),
            if_present: true,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: Vec::new(),
        }),
        PhysicalPlan::Kv(KvOp::Transfer {
            collection: coll.clone(),
            declared_columns: KvDeclaredColumns::none(),
            source_key: b"k_src".to_vec(),
            dest_key: b"k_dst".to_vec(),
            field: "bal".to_string(),
            amount: TransferAmount::Float(10.0),
            debit_surrogate: Surrogate::new(2),
            credit_surrogate: Surrogate::new(3),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        }),
        PhysicalPlan::Kv(KvOp::TransferItem {
            source_collection: coll,
            dest_collection: dest_coll,
            declared_columns: KvDeclaredColumns::none(),
            item_key: b"k_item_src".to_vec(),
            dest_key: b"k_item_dst".to_vec(),
            surrogate: Surrogate::new(5),
            source_rls_write_check: RlsWriteCheck::NoPolicyApplies,
            dest_rls_write_check: RlsWriteCheck::NoPolicyApplies,
        }),
    ];

    for plan in &write_plans {
        let PhysicalPlan::Kv(op) = plan else {
            unreachable!();
        };
        let r = core.execute_stage_kv(&task, TID, txn_id, op);
        assert_eq!(r.status, Status::Ok, "{:?}", r.error_code);
    }

    let ck_c = (DatabaseId::DEFAULT, TenantId::new(TID), "c".to_string());
    let ck_d = (DatabaseId::DEFAULT, TenantId::new(TID), "dest".to_string());
    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    assert!(
        matches!(
            overlay
                .get_ttl_by_doc_id(&ck_c, &kv_row_identity(b"k_fs"))
                .unwrap(),
            Some(StagedTtl::ExpireAt(_))
        ),
        "FieldSet must keep the row's expiry"
    );
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&ck_c, &kv_row_identity(b"k_item_src"))
            .unwrap(),
        Some(StagedTtl::Persist),
        "the tombstoned source row must carry no expiry"
    );
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&ck_c, &kv_row_identity(b"k_item_src"))
            .unwrap(),
        Some(StagedTtl::Persist),
        "tombstoned k_item_src must clear prior ExpireAt to Persist"
    );

    // A balance transfer keeps each row's own expiry.
    for k in [b"k_src".as_slice(), b"k_dst"] {
        assert_eq!(
            overlay
                .get_ttl_by_doc_id(&ck_c, &kv_row_identity(k))
                .unwrap(),
            Some(StagedTtl::ExpireAt(now + 60_000))
        );
    }

    // The moved row holds the source row's staged expiry.
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&ck_d, &kv_row_identity(b"k_item_dst"))
            .unwrap(),
        Some(StagedTtl::ExpireAt(now + 60_000))
    );

    // Rollback to savepoint restores ExpireAt on all 5 keys.
    core.txn_overlay_mut(txn_id).rollback_to(sp).unwrap();
    let overlay = core.txn_overlays.get(&txn_id).unwrap();
    for (ck, k) in [
        (&ck_c, b"k_fs".as_slice()),
        (&ck_c, b"k_src"),
        (&ck_c, b"k_dst"),
        (&ck_c, b"k_item_src"),
        (&ck_d, b"k_item_dst"),
    ] {
        assert!(
            matches!(
                overlay.get_ttl_by_doc_id(ck, &kv_row_identity(k)).unwrap(),
                Some(StagedTtl::ExpireAt(_))
            ),
            "rollback must restore ExpireAt on {k:?}"
        );
    }

    // Commit Expire + FieldSet/Transfer/TransferItem end-to-end and verify
    // preserved TTLs survive commit.
    let mut commit_plans = Vec::new();
    for (c_name, k) in [
        ("c", b"k_fs".as_slice()),
        ("c", b"k_src"),
        ("c", b"k_dst"),
        ("c", b"k_item_src"),
        ("dest", b"k_item_dst"),
    ] {
        commit_plans.push(PhysicalPlan::Kv(KvOp::Expire {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, c_name),
            key: k.to_vec(),
            ttl_ms: 60_000,
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
        }));
    }
    commit_plans.extend(write_plans);
    let resp = core.commit_plans_for_test(&task, TID, &commit_plans, 91);
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    let updated = core.kv_engine.get_ttl_meta(did, TID, "c", b"k_fs").unwrap();
    assert!(updated.has_ttl, "a field update keeps the expiry");
    for k in [b"k_src".as_slice(), b"k_dst"] {
        let meta = core.kv_engine.get_ttl_meta(did, TID, "c", k).unwrap();
        assert!(meta.has_ttl, "a transferred balance keeps its expiry");
    }
    let moved = core
        .kv_engine
        .get_ttl_meta(did, TID, "dest", b"k_item_dst")
        .unwrap();
    assert!(moved.has_ttl, "the moved row keeps the source expiry");
}

#[test]
fn staged_transfer_item_refuses_a_protected_destination_row() {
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
        ("c", b"item".as_slice(), "bob", 1),
        ("dest", b"held".as_slice(), "alice", 2),
    ] {
        core.kv_engine
            .put(KvPutParams {
                database_id: DatabaseId::DEFAULT.as_u64(),
                tenant_id: TID,
                collection,
                key,
                value: &owned_by(owner),
                ttl_ms: 0,
                now_ms: current_ms(),
                surrogate: Surrogate::new(surrogate),
            })
            .expect("seed kv");
    }

    let op = KvOp::TransferItem {
        source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dest"),
        declared_columns: KvDeclaredColumns::none(),
        item_key: b"item".to_vec(),
        dest_key: b"held".to_vec(),
        surrogate: Surrogate::new(2),
        source_rls_write_check: bob_only.clone(),
        dest_rls_write_check: bob_only,
    };
    let resp = core.execute_stage_kv(&make_default_task(), TID, TxnId::new(31), &op);
    assert_eq!(resp.status, Status::Error);
}

#[test]
fn staged_transfer_item_gives_the_destination_the_source_expiry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let did = DatabaseId::DEFAULT.as_u64();
    let now = current_ms();
    core.epoch_system_ms = Some(now as i64);
    for (collection, key, ttl_ms, surrogate) in [
        ("c", b"timed".as_slice(), 60_000u64, 1u32),
        ("c", b"permanent", 0, 2),
        ("dest", b"over_timed", 90_000, 3),
    ] {
        core.kv_engine
            .put(KvPutParams {
                database_id: did,
                tenant_id: TID,
                collection,
                key,
                value: &map_body(1),
                ttl_ms,
                now_ms: now,
                surrogate: Surrogate::new(surrogate),
            })
            .expect("seed kv");
    }

    let txn_id = TxnId::new(41);
    let savepoint = core
        .txn_overlays
        .get(&txn_id)
        .map_or(0, |overlay| overlay.journal_len());
    for (item, dest, surrogate) in [
        (b"timed".as_slice(), b"moved".as_slice(), 4u32),
        (b"permanent", b"over_timed", 3),
    ] {
        let op = KvOp::TransferItem {
            source_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            dest_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dest"),
            declared_columns: KvDeclaredColumns::none(),
            item_key: item.to_vec(),
            dest_key: dest.to_vec(),
            surrogate: Surrogate::new(surrogate),
            source_rls_write_check: RlsWriteCheck::NoPolicyApplies,
            dest_rls_write_check: RlsWriteCheck::NoPolicyApplies,
        };
        let resp = core.execute_stage_kv(&make_default_task(), TID, txn_id, &op);
        assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
    }

    let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), "dest".to_string());
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"moved"))
            .expect("ttl"),
        Some(StagedTtl::ExpireAt(now + 60_000))
    );
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"over_timed"))
            .expect("ttl"),
        None
    );

    // The savepoint rewind drops the carried expiry with the move.
    core.txn_overlay_mut(txn_id)
        .rollback_to(savepoint)
        .expect("rollback");
    let overlay = core.txn_overlays.get(&txn_id).expect("overlay");
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&coll_key, &kv_row_identity(b"moved"))
            .expect("ttl"),
        None
    );
}

/// An update inside a transaction judges the row it replaces. Wrong value: `Ok`,
/// the row passes to the writer. Mutation that turns it red: judge only the new
/// image in the field set or the predicate update.
#[test]
fn staged_updates_judge_the_row_they_replace() {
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
    core.kv_engine
        .put(KvPutParams {
            database_id: DatabaseId::DEFAULT.as_u64(),
            tenant_id: TID,
            collection: "c",
            key: b"held",
            value: &owned_by("alice"),
            ttl_ms: 0,
            now_ms: current_ms(),
            surrogate: Surrogate::new(1),
        })
        .expect("seed kv");

    let updates = vec![(
        "owner".to_string(),
        UpdateValue::Literal(
            nodedb_types::value_to_msgpack(&Value::String("bob".into())).expect("literal"),
        ),
    )];
    let ops = [
        KvOp::FieldSet {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            declared_columns: KvDeclaredColumns::none(),
            key: b"held".to_vec(),
            updates: updates.clone(),
            surrogate: Surrogate::new(1),
            if_present: true,
            rls_write_check: bob_only.clone(),
            returning: None,
            rls_filters: Vec::new(),
        },
        KvOp::PredicateUpdate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
            declared_columns: KvDeclaredColumns::none(),
            filters: Vec::new(),
            updates,
            rls_write_check: bob_only,
            returning: None,
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    ];
    let task = make_default_task();
    for (n, op) in ops.iter().enumerate() {
        let response = core.execute_stage_kv(&task, TID, TxnId::new(60 + n as u64), op);
        assert_eq!(response.status, Status::Error, "{op:?}");
    }
}
