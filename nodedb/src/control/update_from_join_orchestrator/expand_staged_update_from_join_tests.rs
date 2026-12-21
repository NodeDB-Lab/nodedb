use std::sync::Arc;

use nodedb_physical::physical_plan::{DocumentPageSource, RowSource, UpdateValue};
use nodedb_query::SqlExpr;
use nodedb_types::{
    CollectionKey, DatabaseId, QualifiedCollection, RlsWriteCheck, SystemTimeScope,
};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::wal::WalManager;

#[tokio::test]
async fn pending_injection_is_rejected_before_resolve() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(
        WalManager::open_for_testing(&dir.path().join("expand-staged-uf.wal")).expect("wal"),
    );
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    for name in ["dst", "src"] {
        let c = StoredCollection::stamped_for_test(1, name, "owner");
        state
            .credentials
            .catalog()
            .put_collection(DatabaseId::DEFAULT, &c)
            .expect("put collection");
    }
    let identity = AuthenticatedIdentity::new_internal_service(
        0,
        "_expand_staged_uf_test",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let vshard_id = CollectionKey::from_qualified_str(DatabaseId::DEFAULT, "dst")
        .expect("key")
        .vshard();
    let task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id,
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::UpdateFromJoin {
            target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
            source: RowSource::DocumentPages(DocumentPageSource {
                collection: QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
                filters: Vec::new(),
                rls_filters: Vec::new(),
                system_time: SystemTimeScope::Current,
                offset: 0,
                limit: Some(0),
                column_map: Vec::new(),
            }),
            source_alias: "s".into(),
            target_join_col: "id".into(),
            source_join_col: "id".into(),
            updates: vec![("v".into(), UpdateValue::Expr(SqlExpr::Column("s.v".into())))],
            target_filters: Vec::new(),
            returning: None,
            source_rows: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::pending_injection(),
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            target_system_time: SystemTimeScope::Current,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };

    let res =
        resolve_and_emit_update_from_join_ops(&state, &identity, TenantId::new(1), &task).await;
    assert!(
        matches!(res, Err(crate::Error::Internal { .. })),
        "expected Error::Internal for PendingInjection, got {res:?}"
    );
}
