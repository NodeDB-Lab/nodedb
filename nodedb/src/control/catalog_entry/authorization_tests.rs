use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::security::catalog::StoredCollection;

#[test]
fn a_collection_bears_authorization_and_a_sequence_does_not() {
    assert!(
        CatalogEntry::PutCollection(Box::new(StoredCollection::new(1, "a", "b")))
            .bears_authorization()
    );
    assert!(
        !CatalogEntry::DeleteSequence {
            database_id: 0,
            tenant_id: 1,
            name: "c".into(),
            target_descriptor_version: 0,
            target_hlc: nodedb_types::Hlc::ZERO,
        }
        .bears_authorization()
    );
}
