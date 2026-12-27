use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::wal::WalManager;
use nodedb_types::{CollectionType, TenantId};

#[tokio::test]
async fn create_index_refuses_columnar_timeseries_and_spatial_collections() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("idx-refuse.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 1);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "owner",
        TenantId::new(1),
        vec![Role::ReadWrite],
        false,
        None,
        DatabaseSet::All,
    );
    let catalog = state.credentials.catalog();

    for (name, ct, unique, if_not_exists) in [
        ("col_tbl", CollectionType::columnar(), false, false),
        ("col_uniq", CollectionType::columnar(), true, true),
        (
            "ts_tbl",
            CollectionType::timeseries("ts", "1h"),
            true,
            false,
        ),
        ("sp_tbl", CollectionType::spatial("geom"), false, false),
    ] {
        let mut stored = StoredCollection::stamped_for_test(1, name, "owner");
        stored.collection_type = ct;
        catalog
            .put_collection(DatabaseId::DEFAULT, &stored)
            .expect("put collection");

        let err = create_index(
            &state,
            &identity,
            &CreateIndexRequest {
                is_unique: unique,
                index_name_opt: None,
                collection: name,
                field: "v",
                case_insensitive: false,
                where_condition: None,
                database_id: DatabaseId::DEFAULT,
                if_not_exists,
            },
        )
        .await
        .expect_err("columnar-family secondary index must be refused");
        assert_eq!(err.sqlstate, "0A000", "{name}: {err:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn create_index_batches_ready_record_and_owner() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "owner",
        TenantId::new(1),
        vec![Role::ReadWrite],
        false,
        None,
        DatabaseSet::All,
    );
    let coll = StoredCollection::new(1, "items", "owner");
    crate::control::metadata_proposer::propose_catalog_entry_async(
        state,
        &CatalogEntry::PutCollection(Box::new(coll)),
    )
    .await
    .expect("create collection");

    create_index(
        state,
        &identity,
        &CreateIndexRequest {
            is_unique: false,
            index_name_opt: Some("idx_items_sku"),
            collection: "items",
            field: "sku",
            case_insensitive: false,
            where_condition: None,
            database_id: DatabaseId::DEFAULT,
            if_not_exists: false,
        },
    )
    .await
    .expect("create index");

    let catalog = state.credentials.catalog();
    let stored = catalog
        .get_committed_collection(DatabaseId::DEFAULT, 1, "items")
        .expect("read collection")
        .expect("collection exists");
    let idx = stored
        .indexes
        .iter()
        .find(|i| i.name == "idx_items_sku")
        .expect("index exists on collection");
    assert_eq!(idx.state, IndexBuildState::Ready);

    let record = catalog
        .get_committed_index_record(DatabaseId::DEFAULT.as_u64(), 1, "idx_items_sku")
        .expect("read index record")
        .expect("index record exists");
    assert_eq!(record.kind, IndexKind::Secondary);
    assert_eq!(record.collection, "items");

    assert_eq!(
        state
            .permissions
            .get_owner(
                IndexKind::Secondary.owner_object_type(),
                DatabaseId::DEFAULT.as_u64(),
                TenantId::new(1),
                "idx_items_sku",
            )
            .as_deref(),
        Some("owner")
    );

    cluster.shutdown().await;
}

/// A partial index whose predicate does not parse is refused. Without the
/// predicate the index would hold every row.
#[tokio::test]
async fn create_index_refuses_a_predicate_that_does_not_parse() {
    let dir = tempfile::tempdir().expect("tmpdir");
    let wal = std::sync::Arc::new(
        WalManager::open_for_testing(&dir.path().join("idx-predicate.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 1);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "owner",
        TenantId::new(1),
        vec![Role::ReadWrite],
        false,
        None,
        DatabaseSet::All,
    );
    state
        .credentials
        .catalog()
        .put_collection(
            DatabaseId::DEFAULT,
            &StoredCollection::stamped_for_test(1, "docs", "owner"),
        )
        .expect("put collection");
    let err = create_index(
        &state,
        &identity,
        &CreateIndexRequest {
            is_unique: false,
            index_name_opt: None,
            collection: "docs",
            field: "v",
            case_insensitive: false,
            where_condition: Some("(status = 'active'"),
            database_id: DatabaseId::DEFAULT,
            if_not_exists: false,
        },
    )
    .await
    .expect_err("a predicate that does not parse must be refused");
    assert_eq!(err.sqlstate, "0A000", "{err:?}");
    assert!(err.message.contains("status = 'active'"), "{err:?}");
}
