use super::*;
use crate::control::security::identity::{DatabaseSet, Role};
use crate::control::server::shared::session::DetachedTxnScope;
use crate::types::TenantId;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn delete_edges_rejects_nul_bytes_in_endpoints() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = std::sync::Arc::clone(&cluster.state);
    let stored_coll = crate::control::security::catalog::StoredCollection::stamped_for_test(
        1, "social", "nodedb",
    );
    crate::control::catalog_entry::apply::apply_to(
        &crate::control::catalog_entry::CatalogEntry::PutCollection(Box::new(stored_coll)),
        state.credentials.catalog(),
    )
    .expect("seed collection");

    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "nodedb",
        TenantId::new(1),
        vec![Role::Superuser],
        true,
        None,
        DatabaseSet::All,
    );
    let txn_scope = DetachedTxnScope::new();
    let txn_ctx = txn_scope.ctx();

    let err = delete_edges(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "social".to_string(),
        vec![EdgeRemoval {
            src: "a\0b".to_string(),
            dst: "c".to_string(),
            label: "KNOWS".to_string(),
            edge_id: String::new(),
        }],
        &txn_ctx,
    )
    .await
    .expect_err("src NUL byte must be rejected");
    assert_eq!(err.sqlstate, "42601");

    let err = delete_edges(
        &state,
        &identity,
        DatabaseId::DEFAULT,
        "social".to_string(),
        vec![EdgeRemoval {
            src: "a".to_string(),
            dst: "b\0c".to_string(),
            label: "KNOWS".to_string(),
            edge_id: String::new(),
        }],
        &txn_ctx,
    )
    .await
    .expect_err("dst NUL byte must be rejected");
    assert_eq!(err.sqlstate, "42601");

    cluster.shutdown().await;
}
