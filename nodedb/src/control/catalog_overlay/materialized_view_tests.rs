use super::*;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

fn stored(name: &str) -> StoredMaterializedView {
    StoredMaterializedView {
        database_id: 2,
        tenant_id: 1,
        name: name.to_owned(),
        source: "orders".into(),
        query_sql: "SELECT * FROM orders".into(),
        refresh_mode: "auto".into(),
        owner: "alice".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: Default::default(),
    }
}

fn put(name: &str) -> CatalogEntry {
    CatalogEntry::PutMaterializedView(Box::new(stored(name)))
}

fn delete(name: &str) -> CatalogEntry {
    CatalogEntry::DeleteMaterializedView {
        database_id: 2,
        tenant_id: 1,
        name: name.to_owned(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn resolve(
    name: &str,
    committed: Option<StoredMaterializedView>,
) -> Option<StoredMaterializedView> {
    resolve_materialized_view(2, 1, name, committed)
}

#[tokio::test]
async fn a_buffered_create_is_visible_to_the_same_transaction() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put("mv_a")));
        let resolved = resolve("mv_a", None).expect("buffered create resolves");
        assert_eq!(resolved.name, "mv_a");
    })
    .await;
}

/// The overlay keys on the database too, so a buffered create in one
/// database never answers a lookup in another.
#[tokio::test]
async fn a_buffered_create_of_another_database_is_invisible() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put("mv_a")));
        assert!(resolve_materialized_view(3, 1, "mv_a", None).is_none());
    })
    .await;
}

#[tokio::test]
async fn create_then_drop_in_one_transaction_resolves_to_nothing() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("mv_a"));
        ddl_buffer::try_buffer(delete("mv_a"));
        assert!(resolve("mv_a", None).is_none());
    })
    .await;
}
