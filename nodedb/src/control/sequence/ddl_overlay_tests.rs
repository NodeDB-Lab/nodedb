use super::*;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

fn put(database_id: u64, tenant_id: u64, name: &str) -> CatalogEntry {
    CatalogEntry::PutSequence(Box::new(StoredSequence::new(
        database_id,
        tenant_id,
        name.to_owned(),
        "alice".into(),
    )))
}

fn delete(database_id: u64, tenant_id: u64, name: &str) -> CatalogEntry {
    CatalogEntry::DeleteSequence {
        database_id,
        tenant_id,
        name: name.to_owned(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[tokio::test]
async fn resolves_a_buffered_create_by_materializing_it() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put(4, 1, "orders_seq")));
        let value = resolve(4, 1, "orders_seq", |h| h.nextval().unwrap());
        assert_eq!(value, Some(1));
    })
    .await;
}

#[tokio::test]
async fn reuses_the_same_materialized_handle_across_calls() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put(4, 1, "orders_seq")));
        assert_eq!(
            resolve(4, 1, "orders_seq", |h| h.nextval().unwrap()),
            Some(1)
        );
        assert_eq!(
            resolve(4, 1, "orders_seq", |h| h.nextval().unwrap()),
            Some(2)
        );
    })
    .await;
}

#[tokio::test]
async fn a_buffered_create_then_drop_resolves_to_nothing() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put(4, 1, "orders_seq"));
        ddl_buffer::try_buffer(delete(4, 1, "orders_seq"));
        assert!(resolve(4, 1, "orders_seq", |h| h.nextval().unwrap()).is_none());
    })
    .await;
}

/// A buffered create in one database must not resolve for another.
#[tokio::test]
async fn another_database_does_not_resolve_the_same_name() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put(4, 1, "orders_seq"));
        assert!(resolve(5, 1, "orders_seq", |h| h.nextval().unwrap()).is_none());
    })
    .await;
}

#[tokio::test]
async fn an_unrelated_name_does_not_resolve() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put(4, 1, "orders_seq"));
        assert!(resolve(4, 1, "invoices_seq", |h| h.nextval().unwrap()).is_none());
    })
    .await;
}
