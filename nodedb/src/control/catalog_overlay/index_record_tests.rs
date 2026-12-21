use super::*;
use crate::control::security::catalog::index_record::IndexKind;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

fn stored(name: &str) -> StoredIndexRecord {
    StoredIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_owned(),
        kind: IndexKind::Vector,
        collection: "docs".to_owned(),
        fields: vec!["embedding".to_owned()],
        is_active: true,
        state: crate::control::security::catalog::IndexRecordState::Ready,
        analyzer: None,
        fuzzy_default: None,
    }
}

fn put(name: &str) -> CatalogEntry {
    CatalogEntry::PutIndexRecord(Box::new(stored(name)))
}

fn delete(name: &str) -> CatalogEntry {
    CatalogEntry::DeleteIndexRecord {
        database_id: 0,
        tenant_id: 1,
        name: name.to_owned(),
        collection: "docs".to_owned(),
        kind: IndexKind::Vector,
    }
}

fn resolve(name: &str, committed: Option<StoredIndexRecord>) -> Option<StoredIndexRecord> {
    resolve_index_record(0, 1, name, committed)
}

#[tokio::test]
async fn a_buffered_create_is_visible_to_the_same_transaction() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put("idx_a")));
        let resolved = resolve("idx_a", None).expect("buffered create resolves");
        assert_eq!(resolved.name, "idx_a");
    })
    .await;
}

#[tokio::test]
async fn create_then_drop_in_one_transaction_resolves_to_nothing() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("idx_a"));
        ddl_buffer::try_buffer(delete("idx_a"));
        assert!(resolve("idx_a", None).is_none());
    })
    .await;
}

#[tokio::test]
async fn the_listing_shows_a_buffered_create_and_hides_a_buffered_drop() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(put("idx_new"));
        ddl_buffer::try_buffer(delete("idx_old"));
        let names: Vec<String> = resolve_index_records(0, 1, vec![stored("idx_old")])
            .into_iter()
            .map(|record| record.name)
            .collect();
        assert_eq!(names, vec!["idx_new".to_string()]);
    })
    .await;
}

#[tokio::test]
async fn outside_a_transaction_the_committed_row_wins() {
    conn_scope::scoped(async {
        assert!(resolve("idx_a", None).is_none());
        assert!(resolve("idx_a", Some(stored("idx_a"))).is_some());
    })
    .await;
}
