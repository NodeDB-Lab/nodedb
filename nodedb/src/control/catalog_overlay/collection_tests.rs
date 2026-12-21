use super::*;
use crate::control::server::shared::session::conn_scope;

const TENANT: u64 = 7;

fn stored(name: &str) -> StoredCollection {
    StoredCollection::new(TENANT, name, "alice")
}

fn put(name: &str) -> CatalogEntry {
    CatalogEntry::PutCollection(Box::new(stored(name)))
}

fn deactivate(name: &str) -> CatalogEntry {
    CatalogEntry::DeactivateCollection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: TENANT,
        name: name.to_owned(),
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn purge(name: &str) -> CatalogEntry {
    CatalogEntry::PurgeCollection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: TENANT,
        name: name.to_owned(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn resolve(name: &str, committed: Option<StoredCollection>) -> Option<StoredCollection> {
    resolve_collection(DatabaseId::DEFAULT, TENANT, name, committed)
}

#[tokio::test]
async fn outside_a_transaction_the_committed_row_wins() {
    conn_scope::scoped(async {
        assert!(resolve("orders", None).is_none());
        assert!(resolve("orders", Some(stored("orders"))).is_some());
    })
    .await;
}

#[tokio::test]
async fn a_buffered_create_is_visible_to_the_same_transaction() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put("orders")));
        let resolved = resolve("orders", None).expect("buffered create resolves");
        assert_eq!(resolved.name, "orders");
        assert!(resolved.is_active);
    })
    .await;
}

#[tokio::test]
async fn a_buffered_create_does_not_leak_to_another_name() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put("orders")));
        assert!(resolve("invoices", None).is_none());
    })
    .await;
}

#[tokio::test]
async fn create_then_purge_in_one_transaction_resolves_to_nothing() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("orders"));
        ddl_buffer::try_buffer(purge("orders"));
        assert!(resolve("orders", None).is_none());
    })
    .await;
}

#[tokio::test]
async fn a_buffered_soft_drop_hides_a_committed_collection() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(deactivate("orders"));
        let resolved = resolve("orders", Some(stored("orders"))).expect("row is kept");
        assert!(
            !resolved.is_active,
            "a soft-dropped collection must read back inactive inside its own transaction"
        );
    })
    .await;
}

#[tokio::test]
async fn a_buffered_alter_shadows_the_committed_shape() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        let mut altered = stored("orders");
        altered.fields.push(("total".into(), "INT".into()));
        ddl_buffer::try_buffer(CatalogEntry::PutCollection(Box::new(altered)));
        let resolved = resolve("orders", Some(stored("orders"))).expect("row resolves");
        assert!(
            resolved.fields.iter().any(|(field, _)| field == "total"),
            "the altered shape must win over the committed one"
        );
    })
    .await;
}

#[tokio::test]
async fn if_absent_never_clobbers_an_existing_shape() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        let mut announced = stored("orders");
        announced.fields.push(("ghost".into(), "INT".into()));
        ddl_buffer::try_buffer(CatalogEntry::PutCollectionIfAbsent(Box::new(announced)));
        let resolved = resolve("orders", Some(stored("orders"))).expect("row resolves");
        assert!(resolved.fields.iter().all(|(field, _)| field != "ghost"));
    })
    .await;
}

#[tokio::test]
async fn another_tenant_is_untouched() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("orders"));
        assert!(resolve_collection(DatabaseId::DEFAULT, TENANT + 1, "orders", None).is_none());
    })
    .await;
}

#[tokio::test]
async fn a_listing_reflects_creates_drops_and_purges() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("fresh"));
        ddl_buffer::try_buffer(deactivate("legacy"));
        ddl_buffer::try_buffer(purge("gone"));
        let rows = resolve_tenant_collections(
            DatabaseId::DEFAULT,
            TENANT,
            vec![stored("legacy"), stored("gone")],
        );
        let names: Vec<&str> = rows.iter().map(|row| row.name.as_str()).collect();
        assert!(
            names.contains(&"fresh"),
            "buffered create appears: {names:?}"
        );
        assert!(
            !names.contains(&"gone"),
            "buffered purge removes: {names:?}"
        );
        let legacy = rows
            .iter()
            .find(|row| row.name == "legacy")
            .expect("soft-dropped row is kept");
        assert!(!legacy.is_active);
    })
    .await;
}

#[tokio::test]
async fn a_discarded_buffer_leaves_nothing_visible() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("orders"));
        ddl_buffer::discard();
        assert!(
            resolve("orders", None).is_none(),
            "ROLLBACK discards the buffer, so the overlay must vanish with it"
        );
    })
    .await;
}
