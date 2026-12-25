use super::*;
use crate::control::security::catalog::StoredCollection;
use crate::control::server::shared::session::ddl_buffer::BufferedDdl;

const TENANT: u64 = 3;

fn buffered(entry: CatalogEntry) -> BufferedDdl {
    BufferedDdl {
        entry,
        audit: None,
        effects: Vec::new(),
        create_must_be_absent: false,
        guard: None,
        seen: None,
    }
}

fn put(name: &str) -> BufferedDdl {
    buffered(CatalogEntry::PutCollection(Box::new(
        StoredCollection::new(TENANT, name, "alice"),
    )))
}

fn purge(name: &str) -> BufferedDdl {
    buffered(CatalogEntry::PurgeCollection {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: TENANT,
        name: name.to_owned(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    })
}

#[test]
fn each_collection_is_restored_once_in_first_mention_order() {
    let batch = vec![
        put("orders"),
        put("invoices"),
        put("orders"),
        purge("orders"),
    ];
    let names: Vec<String> = targets(&batch)
        .into_iter()
        .map(|(_, _, name)| name)
        .collect();
    assert_eq!(names, vec!["orders".to_owned(), "invoices".to_owned()]);
}

#[test]
fn non_collection_entries_are_not_targets() {
    let batch = vec![buffered(CatalogEntry::DeleteSequence {
        database_id: 0,
        tenant_id: TENANT,
        name: "orders_seq".to_owned(),
        target_descriptor_version: 0,
        target_hlc: nodedb_types::Hlc::ZERO,
    })];
    assert!(targets(&batch).is_empty());
}
