// SPDX-License-Identifier: BUSL-1.1

//! Unit tests for `#570` vector index backfill across schemaless and strict
//! document collections (`execute_set_vector_params`, idempotent
//! `post_apply`, bitemporal `sys_from`, fail-closed preflight, and teardown).

use std::collections::HashMap;

use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::vector_distance::DistanceMetric;
use nodedb_types::{DatabaseId, RlsWriteCheck, StorageKey, Surrogate, Value};

use crate::bridge::envelope::{ErrorCode, Priority, Status};
use crate::data::executor::core_loop::tests::{make_core, make_default_task};
use crate::data::executor::handlers::point::put::PointPutExec;
use crate::data::executor::handlers::vector::SetVectorParamsInput;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::CollectionConfig;
use crate::types::TenantId;

fn task_with_priority(priority: Priority) -> ExecutionTask {
    let mut req = make_default_task().request;
    req.priority = priority;
    ExecutionTask::new(req)
}

fn msgpack_doc(fields: Vec<(&str, Value)>) -> Vec<u8> {
    let mut map = HashMap::with_capacity(fields.len());
    for (k, v) in fields {
        map.insert(k.to_string(), v);
    }
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode doc")
}

fn f32_array(vals: &[f32]) -> Value {
    Value::Array(vals.iter().map(|v| Value::Float(f64::from(*v))).collect())
}

#[test]
fn schemaless_unnamed_backfill_idempotent_post_apply_and_drop_teardown() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;
    let coll = "notes";

    let s1 = Surrogate::new(1);
    let s2 = Surrogate::new(2);
    let s3 = Surrogate::new(3);
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(s1),
            &msgpack_doc(vec![
                ("id", Value::String("n1".into())),
                ("embedding", f32_array(&[1.0, 0.0])),
            ]),
            5,
        )
        .expect("put s1");
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(s2),
            &msgpack_doc(vec![
                ("id", Value::String("n2".into())),
                ("embedding", f32_array(&[0.0, 1.0])),
            ]),
            6,
        )
        .expect("put s2");
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(s3),
            &msgpack_doc(vec![("id", Value::String("n3".into()))]),
            7,
        )
        .expect("put s3 without embedding");

    let normal_task = task_with_priority(Priority::Normal);
    let resp = core.execute_set_vector_params(SetVectorParamsInput {
        task: &normal_task,
        tid,
        collection: coll,
        field_name: "",
        dim: 2,
        m: 16,
        ef_construction: 200,
        metric: "cosine",
        index_type: "hnsw",
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
    });
    assert_eq!(resp.status, Status::Ok, "{resp:?}");

    let target = core.resolve_target_store_key(db, tid, coll, "");
    assert_eq!(target.effective_field, "embedding");
    let vec_coll = core
        .vector_collections
        .get(&target.store_key)
        .expect("backfilled store_key");
    assert_eq!(vec_coll.live_count(), 2);
    assert_eq!(vec_coll.params().metric, DistanceMetric::Cosine);
    assert_eq!(vec_coll.vector_for_surrogate(s1), Some(vec![1.0, 0.0]));
    assert_eq!(vec_coll.vector_for_surrogate(s2), Some(vec![0.0, 1.0]));
    assert!(core.vector_doc_map.contains_key(&(
        DatabaseId::DEFAULT,
        TenantId::new(tid),
        coll.to_string(),
        "embedding".to_string(),
        StorageKey::for_surrogate(s1),
    )));

    // Committed catalog post_apply delivers the identical config at Priority::Background.
    let bg_task = task_with_priority(Priority::Background);
    let replay_resp = core.execute_set_vector_params(SetVectorParamsInput {
        task: &bg_task,
        tid,
        collection: coll,
        field_name: "",
        dim: 2,
        m: 16,
        ef_construction: 200,
        metric: "cosine",
        index_type: "hnsw",
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
    });
    assert_eq!(replay_resp.status, Status::Ok, "{replay_resp:?}");
    assert_eq!(core.vector_collections[&target.store_key].live_count(), 2);

    // Dropping the unnamed index must tear down both config_key and store_key plus reverse map.
    let drop_resp = core.execute_drop_vector_index(&normal_task, tid, coll, "");
    assert_eq!(drop_resp.status, Status::Ok, "{drop_resp:?}");
    assert!(!core.vector_collections.contains_key(&target.store_key));
    assert!(!core.index_configs.contains_key(&target.config_key));
    assert!(!core.vector_params.contains_key(&target.config_key));
    assert!(!core.declared_dims.contains_key(&target.config_key));
    assert!(core.vector_doc_map.is_empty());
}

#[test]
fn strict_collection_preexisting_rows_backfill_replaces_implicit_index() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;
    let task = task_with_priority(Priority::Normal);

    for (coll, ddl_field, metric_name, expected_metric) in [
        (
            "strict_unnamed",
            "",
            "inner_product",
            DistanceMetric::InnerProduct,
        ),
        ("strict_named", "vec", "l2", DistanceMetric::L2),
    ] {
        let schema = StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("vec", ColumnType::Vector(2)),
        ])
        .expect("strict schema");
        core.doc_configs.insert(
            (DatabaseId::DEFAULT, TenantId::new(tid), coll.to_string()),
            CollectionConfig::new(coll).with_storage_mode(StorageMode::Strict { schema }),
        );

        let s1 = Surrogate::new(10);
        let s2 = Surrogate::new(11);
        for (doc_id, surrogate, floats) in [("d1", s1, [1.0f32, 0.0]), ("d2", s2, [0.0f32, 1.0])] {
            let body = msgpack_doc(vec![
                ("id", Value::String(doc_id.into())),
                ("vec", f32_array(&floats)),
            ]);
            let put_resp = core.execute_point_put(
                &task,
                PointPutExec {
                    tid,
                    collection: coll,
                    document_id: doc_id,
                    surrogate,
                    value: &body,
                    returning: None,
                    rls_filters: &[],
                    rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                    resolved_sum_targets: &[],
                    valid_time: Default::default(),
                    expected_version: None,
                },
            );

            assert_eq!(put_resp.status, Status::Ok, "{put_resp:?}");
        }

        let target = core.resolve_target_store_key(db, tid, coll, ddl_field);
        assert_eq!(target.effective_field, "vec");
        // Implicit strict indexing starts with default Cosine and no index_configs entry.
        assert_eq!(
            core.vector_collections[&target.store_key].params().metric,
            DistanceMetric::Cosine
        );
        assert!(!core.index_configs.contains_key(&target.store_key));

        let create_resp = core.execute_set_vector_params(SetVectorParamsInput {
            task: &task,
            tid,
            collection: coll,
            field_name: ddl_field,
            dim: 2,
            m: 16,
            ef_construction: 200,
            metric: metric_name,
            index_type: "hnsw",
            pq_m: 0,
            ivf_cells: 0,
            ivf_nprobe: 0,
        });
        assert_eq!(create_resp.status, Status::Ok, "{create_resp:?}");

        let replaced = &core.vector_collections[&target.store_key];
        assert_eq!(replaced.params().metric, expected_metric);
        assert_eq!(replaced.live_count(), 2);
        assert_eq!(replaced.vector_for_surrogate(s1), Some(vec![1.0, 0.0]));
        assert_eq!(replaced.vector_for_surrogate(s2), Some(vec![0.0, 1.0]));
    }
}

#[test]
fn bitemporal_backfill_preserves_document_sys_from() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;
    let coll = "bt_docs";
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(tid), coll.to_string()),
        CollectionConfig::new(coll).with_bitemporal(true),
    );

    let s1 = Surrogate::new(20);
    let s2 = Surrogate::new(21);
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(s1),
            &msgpack_doc(vec![("emb", f32_array(&[1.0, 0.0]))]),
            10,
        )
        .expect("put at sys_from 10");
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(s2),
            &msgpack_doc(vec![("emb", f32_array(&[0.0, 1.0]))]),
            20,
        )
        .expect("put at sys_from 20");

    let task = task_with_priority(Priority::Normal);
    let resp = core.execute_set_vector_params(SetVectorParamsInput {
        task: &task,
        tid,
        collection: coll,
        field_name: "emb",
        dim: 2,
        m: 16,
        ef_construction: 200,
        metric: "l2",
        index_type: "hnsw",
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
    });
    assert_eq!(resp.status, Status::Ok, "{resp:?}");

    let store_key = core
        .resolve_target_store_key(db, tid, coll, "emb")
        .store_key;
    let vec_coll = &core.vector_collections[&store_key];
    assert_eq!(
        vec_coll.vector_for_surrogate_at(s1, 15),
        Some(vec![1.0, 0.0])
    );
    assert_eq!(vec_coll.vector_for_surrogate_at(s2, 15), None);
    assert_eq!(
        vec_coll.vector_for_surrogate_at(s2, 25),
        Some(vec![0.0, 1.0])
    );
}

#[test]
fn live_preflight_fails_closed_while_background_post_apply_skips_bad_rows() {
    let (mut core, _req_tx, _resp_rx, _dir) = make_core();
    let db = DatabaseId::DEFAULT.as_u64();
    let tid = 1u64;
    let coll = "mixed_dims";

    let bad = Surrogate::new(30);
    let good = Surrogate::new(31);
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(bad),
            &msgpack_doc(vec![("emb", f32_array(&[1.0, 2.0, 3.0, 4.0]))]),
            1,
        )
        .expect("put mismatched row");
    core.sparse
        .put(
            db,
            tid,
            coll,
            &StorageKey::for_surrogate(good),
            &msgpack_doc(vec![("emb", f32_array(&[1.0, 2.0]))]),
            2,
        )
        .expect("put valid row");

    let normal_task = task_with_priority(Priority::Normal);
    let fail_resp = core.execute_set_vector_params(SetVectorParamsInput {
        task: &normal_task,
        tid,
        collection: coll,
        field_name: "emb",
        dim: 2,
        m: 16,
        ef_construction: 200,
        metric: "cosine",
        index_type: "hnsw",
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
    });
    assert_eq!(fail_resp.status, Status::Error, "{fail_resp:?}");
    assert!(matches!(
        fail_resp.error_code.as_deref(),
        Some(ErrorCode::DataException { .. })
    ));
    assert!(core.index_configs.is_empty());
    assert!(core.vector_params.is_empty());
    assert!(core.declared_dims.is_empty());
    assert!(core.vector_collections.is_empty());

    let bg_task = task_with_priority(Priority::Background);
    let ok_resp = core.execute_set_vector_params(SetVectorParamsInput {
        task: &bg_task,
        tid,
        collection: coll,
        field_name: "emb",
        dim: 2,
        m: 16,
        ef_construction: 200,
        metric: "cosine",
        index_type: "hnsw",
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
    });
    assert_eq!(ok_resp.status, Status::Ok, "{ok_resp:?}");
    let store_key = core
        .resolve_target_store_key(db, tid, coll, "emb")
        .store_key;
    assert!(core.index_configs.contains_key(&store_key));
    let vec_coll = &core.vector_collections[&store_key];
    assert_eq!(vec_coll.live_count(), 1);
    assert_eq!(vec_coll.vector_for_surrogate(good), Some(vec![1.0, 2.0]));
    assert_eq!(vec_coll.vector_for_surrogate(bad), None);
}
