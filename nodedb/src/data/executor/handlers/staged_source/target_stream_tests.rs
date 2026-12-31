// SPDX-License-Identifier: BUSL-1.1

use std::collections::{BTreeMap, HashMap};

use nodedb_physical::physical_plan::DocumentResolvedMutation;
use nodedb_query::scan_filter::{FilterOp, ScanFilter};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{
    DatabaseId, QualifiedCollection, RlsWriteCheck, RowIdentity, StorageKey, Surrogate, TenantId,
    Value,
};
use rust_decimal::Decimal;

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core, make_default_task};
use crate::data::executor::doc_format;
use crate::data::executor::strict_format;
use crate::engine::sparse::btree_versioned::VersionedPut;
use crate::types::TxnId;

const TID: u64 = 1;

fn msgpack_obj(pairs: Vec<(&str, Value)>) -> Vec<u8> {
    let map: HashMap<String, Value> = pairs.into_iter().map(|(k, v)| (k.to_owned(), v)).collect();
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode msgpack obj")
}

fn seed_base_doc(core: &mut CoreLoop, coll: &str, sur: u32, pairs: Vec<(&str, Value)>) {
    let bytes = msgpack_obj(pairs);
    let m = DocumentResolvedMutation::Put {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, coll),
        document_id: format!("d{sur}"),
        surrogate: Surrogate::new(sur),
        pk_bytes: Vec::new(),
        value: bytes,
        precondition: None,
        precondition_valid_time: None,
        resolved_sum_targets: Vec::new(),
        valid_time: Default::default(),
    };
    let resp = core.execute_document_resolved_write(
        &make_default_task(),
        TID,
        &[m],
        b"seed",
        &RlsWriteCheck::NoPolicyApplies,
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);
}

#[test]
fn target_hash_matches_source_partition_hash_across_types_and_strict_schema() {
    let coll = "strict_t";
    let schema = StrictSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("k_int", ColumnType::Int64),
        ColumnDef::nullable("k_flt", ColumnType::Float64),
        ColumnDef::nullable("k_str", ColumnType::String),
        ColumnDef::nullable("k_dec", ColumnType::Decimal(None)),
    ])
    .expect("schema");
    let dec = Decimal::new(500, 2);
    let strict_row = Value::Object(HashMap::from([
        ("id".into(), Value::String("r1".into())),
        ("k_int".into(), Value::Integer(5)),
        ("k_flt".into(), Value::Float(5.0)),
        ("k_str".into(), Value::String("5".into())),
        ("k_dec".into(), Value::Decimal(dec)),
    ]));
    let bt = strict_format::value_to_binary_tuple(&strict_row, &schema, "t").expect("binary tuple");
    let msgpack_src = msgpack_obj(vec![("k", Value::Integer(5))]);
    let key = StorageKey::for_surrogate(Surrogate::new(10));

    for seed in [0u64, 1, 7] {
        let src_h = nodedb_query::partition_hash_seeded(&msgpack_src, &["k"], seed).expect("src_h");
        for join_col in ["k_int", "s.k_flt", "k_dec"] {
            let bucket =
                target_join_route_key(key, &bt, Some(&schema), "_id", join_col, coll, false)
                    .expect("route key")
                    .expect("non-null bucket");
            let tgt_h = hash_target_route_key(&bucket, seed);
            assert_eq!(
                tgt_h, src_h,
                "seed={seed}, join_col={join_col} must match source partition_hash_seeded"
            );
        }
        // Under #785, Text("5") is distinct from Integer(5) and matches Text("5").
        let str_bucket =
            target_join_route_key(key, &bt, Some(&schema), "_id", "k_str", coll, false)
                .expect("route key")
                .expect("non-null bucket");
        let src_str_h = nodedb_query::partition_hash_seeded(
            &msgpack_obj(vec![("k", Value::String("5".into()))]),
            &["k"],
            seed,
        )
        .expect("src_str_h");
        assert_eq!(hash_target_route_key(&str_bucket, seed), src_str_h);
        assert_ne!(hash_target_route_key(&str_bucket, seed), src_h);
    }

    // Schemaless identity_column injection for MERGE when body omits `_id`.
    let body_no_id = msgpack_obj(vec![("val", Value::Integer(42))]);
    let sur_key = StorageKey::for_surrogate(Surrogate::new(42));
    let expected_id = sur_key.to_identity();
    let src_with_id = msgpack_obj(vec![("id", Value::String(expected_id.as_str().to_owned()))]);
    let src_h = nodedb_query::partition_hash(&src_with_id, &["id"]).expect("src id hash");

    let no_inject = target_join_route_key(sur_key, &body_no_id, None, "_id", "_id", "c", false)
        .expect("no_inject");
    assert!(no_inject.is_none());

    let injected = target_join_route_key(sur_key, &body_no_id, None, "_id", "t._id", "c", true)
        .expect("injected")
        .expect("bucket");
    assert_eq!(hash_target_route_key(&injected, 0), src_h);
}

#[test]
fn for_each_target_row_merges_overlay_tombstones_puts_additions_filters_and_cuts() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let coll = "stream_t";
    let coll_key = (DatabaseId::DEFAULT, TenantId::new(TID), coll.to_owned());

    seed_base_doc(
        &mut core,
        coll,
        1,
        vec![("k", Value::Integer(1)), ("v", Value::Integer(10))],
    );
    seed_base_doc(
        &mut core,
        coll,
        2,
        vec![("k", Value::Integer(2)), ("v", Value::Integer(20))],
    );
    seed_base_doc(
        &mut core,
        coll,
        3,
        vec![("k", Value::Integer(3)), ("v", Value::Integer(30))],
    );

    // Stage in txn_id: replace sur 1, delete sur 2, add sur 4.
    let txn_id = TxnId::new(55);
    let put1 = msgpack_obj(vec![("k", Value::Integer(1)), ("v", Value::Integer(110))]);
    let put4 = msgpack_obj(vec![("k", Value::Integer(4)), ("v", Value::Integer(40))]);
    {
        let ov = core.txn_overlay_mut(txn_id);
        ov.insert_put(coll_key.clone(), 1, &RowIdentity::from_user_key("d1"), put1)
            .expect("stage put1");
        ov.insert_tombstone(coll_key.clone(), 2, &RowIdentity::from_user_key("d2"))
            .expect("stage del2");
        ov.insert_put(coll_key, 4, &RowIdentity::from_user_key("d4"), put4)
            .expect("stage put4");
    }

    // Full BASE U OVERLAY without filter.
    let mut seen = BTreeMap::new();
    core.for_each_target_row(txn_id, 0, TID, coll, None, None, |key, body| {
        let doc = doc_format::decode_document_value(body)?;
        let v = doc.get("v").and_then(Value::as_i64).expect("v");
        seen.insert(key.surrogate().as_u32(), v);
        Ok(())
    })
    .expect("for_each_target_row");
    assert_eq!(seen, BTreeMap::from([(1, 110), (3, 30), (4, 40)]));

    // Filter `v >= 40` matches updated sur 1 (110) and staged addition sur 4 (40).
    let filter = ScanFilter {
        field: "v".into(),
        op: FilterOp::Gte,
        value: Value::Integer(40),
        clauses: Vec::new(),
        expr: None,
    };
    let mut filtered = BTreeMap::new();
    core.for_each_target_row(txn_id, 0, TID, coll, None, Some(&[filter]), |key, body| {
        let doc = doc_format::decode_document_value(body)?;
        let v = doc.get("v").and_then(Value::as_i64).expect("v");
        filtered.insert(key.surrogate().as_u32(), v);
        Ok(())
    })
    .expect("filtered stream");
    assert_eq!(filtered, BTreeMap::from([(1, 110), (4, 40)]));

    // Versioned `target_cut` sees base rows at or before sys_from = 150 plus overlay.
    let vcoll = "stream_versioned_t";
    let vcoll_key = (DatabaseId::DEFAULT, TenantId::new(TID), vcoll.to_owned());
    core.sparse
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: TID,
            coll: vcoll,
            doc_id: &StorageKey::for_surrogate(Surrogate::new(1)),
            sys_from: 100,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: &msgpack_obj(vec![("v", Value::Integer(10))]),
        })
        .expect("vput 1");
    core.sparse
        .versioned_put(VersionedPut {
            database_id: 0,
            tenant: TID,
            coll: vcoll,
            doc_id: &StorageKey::for_surrogate(Surrogate::new(2)),
            sys_from: 200,
            valid_from_ms: i64::MIN,
            valid_until_ms: i64::MAX,
            body: &msgpack_obj(vec![("v", Value::Integer(20))]),
        })
        .expect("vput 2");
    core.txn_overlay_mut(txn_id)
        .insert_put(
            vcoll_key,
            4,
            &RowIdentity::from_user_key("d4"),
            msgpack_obj(vec![("v", Value::Integer(40))]),
        )
        .expect("stage add v4");

    let mut at_cut = BTreeMap::new();
    core.for_each_target_row(txn_id, 0, TID, vcoll, Some(150), None, |key, body| {
        let doc = doc_format::decode_document_value(body)?;
        let v = doc.get("v").and_then(Value::as_i64).expect("v");
        at_cut.insert(key.surrogate().as_u32(), v);
        Ok(())
    })
    .expect("versioned cut stream");
    assert_eq!(at_cut, BTreeMap::from([(1, 10), (4, 40)]));
}
