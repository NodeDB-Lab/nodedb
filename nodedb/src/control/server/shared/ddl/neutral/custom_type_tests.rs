use std::sync::Arc;

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::identity::DatabaseSet;
use crate::storage::RedbBacked;
use crate::types::TenantId;
use crate::wal::WalManager;

fn test_state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("test.wal")).expect("open test WAL"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    (state, dir)
}

fn superuser() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    )
}

#[tokio::test]
async fn drop_type_propagates_catalog_scan_error_without_dropping() {
    let (state, _dir) = test_state();
    let su = superuser();
    let db_id = DatabaseId::DEFAULT;
    let tenant_id = su.tenant_id.as_u64();

    state.custom_type_registry.register(StoredCustomType {
        database_id: db_id.as_u64(),
        tenant_id,
        name: "status_enum".to_string(),
        def: CustomTypeDef::Enum {
            labels: vec!["open".into(), "closed".into()],
        },
        oid: 70_001,
        created_at: 1,
    });

    let table: redb::TableDefinition<(u64, &str), &[u8]> =
        redb::TableDefinition::new("_system.collections");
    let write_txn = state
        .credentials
        .catalog()
        .redb_database()
        .begin_write()
        .expect("begin write");
    {
        let mut rows = write_txn.open_table(table).expect("open collections table");
        rows.insert((db_id.as_u64(), "1:corrupt_coll"), &[0xc1u8][..])
            .expect("insert corrupt collection row");
    }
    write_txn.commit().expect("commit corrupt collection row");

    let err = drop_type(&state, &su, db_id, "status_enum", false)
        .await
        .expect_err("DROP TYPE must fail when collection catalog scan fails");
    assert_eq!(err.sqlstate, "XX000");
    assert!(
        err.message.contains("catalog scan"),
        "unexpected error message: {}",
        err.message
    );
    assert!(
        state
            .custom_type_registry
            .exists(db_id.as_u64(), tenant_id, "status_enum"),
        "custom type must remain registered after catalog scan error"
    );
}
