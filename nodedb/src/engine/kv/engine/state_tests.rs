use nodedb_types::Surrogate;

use super::*;
use crate::engine::kv::sorted_index::key::{SortColumn, SortDirection, SortKeyEncoder};
use crate::engine::kv::sorted_index::manager::SortedIndexDef;
use crate::engine::kv::sorted_index::window::WindowConfig;
use crate::engine::kv::{
    KvBatchPutParams, KvEntryImage, KvKeyRef, KvPutParams, KvRewriteParams, KvWriteRefusal,
    RegisterIndexParams,
};

const NOW: u64 = 10_000;

fn make_engine() -> KvEngine {
    KvEngine::new(NOW, 16, 0.75, 4, 64, 1000, 1024)
}

fn seed_held_with_conflict(e: &mut KvEngine) -> KvIdentityConflict {
    let doc = nodedb_types::json_to_msgpack(&serde_json::json!({
        "region": "us",
        "score": 100,
        "player_id": "k",
    }))
    .expect("encode row");
    e.put(KvPutParams {
        database_id: 0,
        tenant_id: 1,
        collection: "victim",
        key: b"k",
        value: &doc,
        ttl_ms: 60_000,
        now_ms: NOW,
        surrogate: Surrogate::new(11),
    })
    .expect("seed victim");
    e.register_index(RegisterIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "victim",
        field: "region",
        field_position: 0,
        backfill: true,
        now_ms: NOW,
    })
    .expect("seed index");
    e.seed_conflicting_identity_for_test(0, 2, "colliding", 0, 1, "victim");
    KvIdentityConflict {
        database_id: 0,
        tenant_id: 2,
        collection: "colliding".into(),
        held_database_id: 0,
        held_tenant_id: 1,
        held_collection: "victim".into(),
    }
}

#[test]
fn write_and_restore_paths_propagate_kv_identity_conflict() {
    let mut e = make_engine();
    let expected = seed_held_with_conflict(&mut e);

    let put_err = e
        .put(KvPutParams {
            database_id: 0,
            tenant_id: 2,
            collection: "colliding",
            key: b"k",
            value: b"tamper",
            ttl_ms: 0,
            now_ms: NOW,
            surrogate: Surrogate::new(22),
        })
        .expect_err("put conflict");
    assert_eq!(put_err, KvWriteRefusal::IdentityConflict(expected.clone()));

    let batch_err = e
        .batch_put(KvBatchPutParams {
            database_id: 0,
            tenant_id: 2,
            collection: "colliding",
            entries: &[],
            entry_ttls_ms: &[],
            now_ms: NOW,
            surrogates: &[],
        })
        .expect_err("empty batch conflict");
    assert_eq!(
        batch_err,
        KvWriteRefusal::IdentityConflict(expected.clone())
    );

    let rewrite_err = e
        .rewrite_with_absolute_expiry(
            KvRewriteParams {
                database_id: 0,
                tenant_id: 2,
                collection: "colliding",
                key: b"k",
                value: b"tamper",
                ttl_ms: 0,
                now_ms: NOW,
            },
            0,
        )
        .expect_err("rewrite conflict");
    assert_eq!(
        rewrite_err,
        KvWriteRefusal::IdentityConflict(expected.clone())
    );

    let undo_err = e
        .restore_key_version(
            KvKeyRef {
                database_id: 0,
                tenant_id: 2,
                collection: "colliding",
                key: b"k",
            },
            Some(&KvEntryImage {
                value: b"prior".to_vec(),
                expire_at_ms: 0,
                surrogate: Surrogate::new(22),
                sys_from: 5,
            }),
        )
        .expect_err("restore_key_version conflict");
    assert_eq!(undo_err, KvWriteRefusal::IdentityConflict(expected.clone()));

    assert_eq!(
        e.register_index(RegisterIndexParams {
            database_id: 0,
            tenant_id: 2,
            collection: "colliding",
            field: "f",
            field_position: 0,
            backfill: true,
            now_ms: NOW,
        }),
        Err(expected.clone())
    );
    assert_eq!(
        e.register_sorted_index(
            0,
            2,
            "colliding",
            SortedIndexDef {
                name: "lb".into(),
                collection: "colliding".into(),
                key_column: "player_id".into(),
                encoder: SortKeyEncoder::new(vec![SortColumn {
                    name: "score".into(),
                    direction: SortDirection::Desc,
                }]),
                window: WindowConfig::none(),
            },
        ),
        Err(expected)
    );

    // Victim tenant's table and metadata remain completely intact.
    assert!(e.get(0, 1, "victim", b"k", NOW).is_some());
    assert!(e.has_collection(0, 1, "victim"));
    assert_eq!(e.index_count(0, 1, "victim"), 1);
}

#[test]
fn read_and_delete_paths_do_not_access_or_mutate_colliding_identity() {
    let mut e = make_engine();
    let conflict = seed_held_with_conflict(&mut e);
    assert_eq!(conflict.held_collection, "victim");

    assert!(e.get(0, 2, "colliding", b"k", NOW).is_none());
    assert!(e.export_snapshot(0, 2, "colliding").is_none());
    assert!(e.key_history(0, 2, "colliding", b"k").is_empty());
    assert!(e.key_newest_ordinal(0, 2, "colliding", b"k").is_none());
    assert_eq!(e.collection_len(0, 2, "colliding"), 0);
    assert_eq!(e.collection_mem_usage(0, 2, "colliding"), 0);
    assert!(!e.has_indexes(0, 2, "colliding"));
    assert_eq!(e.index_count(0, 2, "colliding"), 0);
    assert!(
        e.index_lookup_eq(
            0,
            2,
            "colliding",
            "region",
            &nodedb_types::Value::String("us".into())
        )
        .is_empty()
    );
    assert!(!e.has_sorted_indexes(0, 2, "colliding"));
    assert!(!e.has_collection(0, 2, "colliding"));
    assert!(
        e.collection_rows_at(0, 2, "colliding", NOW as i64)
            .is_empty()
    );
    assert!(e.collection_rows(0, 2, "colliding", NOW).is_empty());

    // Non-returning mutation ops return 0/false and leave victim intact.
    assert_eq!(e.delete(0, 2, "colliding", &[b"k".to_vec()], NOW), 0);
    assert!(!e.expire(0, 2, "colliding", b"k", 100, NOW));
    assert!(!e.persist(0, 2, "colliding", b"k"));
    assert!(!e.end_live_row_at(0, 2, "colliding", b"k", 999));
    assert_eq!(e.drop_index(0, 2, "colliding", "region"), 0);
    assert_eq!(e.truncate(0, 2, "colliding"), 0);
    assert_eq!(e.purge_collection(0, 2, "colliding"), 0);

    assert!(e.get(0, 1, "victim", b"k", NOW).is_some());
    assert!(e.has_collection(0, 1, "victim"));
    assert_eq!(e.index_count(0, 1, "victim"), 1);
}
