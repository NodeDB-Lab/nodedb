use nodedb_types::DatabaseId;
use nodedb_types::backup_envelope::EnvelopeMeta;

use super::*;

fn blob_for(coll: &StoredCollection, blob_name: &str) -> StoredCollectionBlob {
    StoredCollectionBlob {
        database_id: DatabaseId::DEFAULT.as_u64(),
        name: blob_name.to_string(),
        bytes: zerompk::to_msgpack_vec(coll).expect("encode collection"),
    }
}

#[test]
fn decode_collection_blob_rejects_foreign_tenant_and_name_mismatch() {
    let foreign = StoredCollection::new(2, "orders", "admin");
    let err = decode_collection_blob(&blob_for(&foreign, "orders"), 1)
        .expect_err("foreign tenant must fail");
    assert!(err.to_string().contains("not tenant 1"), "{err}");

    let own = StoredCollection::new(1, "orders", "admin");
    let err = decode_collection_blob(&blob_for(&own, "other"), 1)
        .expect_err("mismatched blob name must fail");
    assert!(err.to_string().contains("names collection"), "{err}");

    let ok = decode_collection_blob(&blob_for(&own, "orders"), 1).expect("matching tenant");
    assert_eq!(ok.tenant_id, 1);
    assert_eq!(ok.name, "orders");
}

#[tokio::test]
async fn apply_metadata_sections_rejects_foreign_tenant_catalog_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        crate::wal::WalManager::open_for_testing(&dir.path().join("sections.wal")).expect("wal"),
    );
    let (dispatcher, _sides) = crate::bridge::dispatch::Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("shared state");

    let foreign = StoredCollection::new(2, "stolen", "admin");
    let env = Envelope {
        meta: EnvelopeMeta {
            tenant_id: 1,
            source_vshard_count: 1,
            hash_seed: 0,
            snapshot_watermark: 0,
        },
        sections: vec![Section {
            origin_node_id: SECTION_ORIGIN_CATALOG_ROWS,
            body: zerompk::to_msgpack_vec(&vec![blob_for(&foreign, "stolen")]).expect("encode"),
        }],
    };

    let err = match apply_metadata_sections(&state, 1, &env, &DatabaseMap::default()).await {
        Ok(_) => panic!("must refuse cross-tenant catalog row"),
        Err(err) => err,
    };
    assert!(err.to_string().contains("not tenant 1"), "{err}");
    assert!(
        state
            .credentials
            .catalog()
            .get_committed_collection(DatabaseId::DEFAULT, 2, "stolen")
            .expect("catalog query")
            .is_none(),
        "foreign tenant catalog must remain untouched"
    );
}
