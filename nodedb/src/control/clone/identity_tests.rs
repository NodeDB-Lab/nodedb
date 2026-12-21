use super::*;
use nodedb_types::{RowIdentity, StorageKey, Surrogate};

/// The copy of a minted row under a new surrogate keeps the source
/// identity.
#[test]
fn minted_row_copy_keeps_its_identity() {
    let coll = StoredCollection::new(1, "docs", "admin");
    assert!(coll.collection_type.is_schemaless());
    let body = msgpack_scan::build_str_map(&[("content", "a")]);
    let source_key = StorageKey::for_surrogate(Surrogate::new(123));
    let identity = RowIdentity::of_stored_row(&body, None, source_key).into_string();
    assert_eq!(identity, "123");

    let copied = carry_identity(&coll, body, &identity);
    let target_key = StorageKey::for_surrogate(Surrogate::new(456));
    assert_eq!(
        RowIdentity::of_stored_row(&copied, None, target_key).as_str(),
        "123"
    );
}

#[test]
fn body_with_id_is_unchanged() {
    let coll = StoredCollection::new(1, "docs", "admin");
    let body = msgpack_scan::build_str_map(&[("id", "d1"), ("content", "a")]);
    assert_eq!(carry_identity(&coll, body.clone(), "d1"), body);
}
