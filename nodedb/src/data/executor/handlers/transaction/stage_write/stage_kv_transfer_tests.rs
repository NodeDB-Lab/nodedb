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
fn field_set_and_transfers_clear_prior_staged_ttls_and_respect_rollback() {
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
    for (ck, k) in [
        (&ck_c, b"k_fs".as_slice()),
        (&ck_c, b"k_src"),
        (&ck_c, b"k_dst"),
        (&ck_d, b"k_item_dst"),
    ] {
        assert!(
            matches!(
                overlay.get_ttl_by_doc_id(ck, &kv_row_identity(k)).unwrap(),
                Some(StagedTtl::ExpireAt(_))
            ),
            "prior ExpireAt on {k:?} must be preserved across FieldSet/Transfer/TransferItem"
        );
    }
    assert_eq!(
        overlay
            .get_ttl_by_doc_id(&ck_c, &kv_row_identity(b"k_item_src"))
            .unwrap(),
        Some(StagedTtl::Persist),
        "tombstoned k_item_src must clear prior ExpireAt to Persist"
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
    for (c_name, k) in [
        ("c", b"k_fs".as_slice()),
        ("c", b"k_src"),
        ("c", b"k_dst"),
        ("dest", b"k_item_dst"),
    ] {
        let meta = core.kv_engine.get_ttl_meta(did, TID, c_name, k).unwrap();
        assert!(meta.has_ttl, "committed key {k:?} must keep its TTL");
    }
}
