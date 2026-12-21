use std::sync::Arc;

use crate::bridge::dispatch::Dispatcher;
use crate::control::state::SharedState;
use crate::storage::RedbBacked;
use crate::wal::WalManager;

#[test]
fn corrupt_rls_catalog_fails_boot_load() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join("rls-boot-test.wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 16);
    let state = SharedState::new(dispatcher, wal).expect("state");
    let catalog = state.credentials.catalog();

    let table: redb::TableDefinition<&str, &[u8]> =
        redb::TableDefinition::new("_system.rls_policies");
    let write_txn = catalog.redb_database().begin_write().expect("begin write");
    {
        let mut rows = write_txn.open_table(table).expect("open rls table");
        rows.insert("1:secret_docs:deny_other", &[0xc1u8][..])
            .expect("insert corrupt row");
    }
    write_txn.commit().expect("commit corrupt row");

    let err = state
        .load_catalog_host_state()
        .expect_err("corrupt RLS catalog entry must fail boot load");
    assert!(
        matches!(err, crate::Error::Storage { .. }),
        "expected catalog storage error, got {err:?}"
    );
}
