use super::*;

/// A merged multi-tenant snapshot installs each vector collection under
/// the tenant its key names, not the dispatch tenant.
#[test]
fn a_vector_key_carries_its_own_database_and_tenant() {
    assert_eq!(
        parse_vector_snapshot_key("1025:7:1025/emb:field").unwrap(),
        (1025, 7, "1025/emb:field")
    );
}

/// A KV section key names its database and tenant, and the collection
/// keeps its database qualifier.
#[test]
fn a_kv_key_splits_into_database_tenant_and_qualified_name() {
    let (db, tid, collection) = parse_scoped_snapshot_key("1025:7:1025/orders").unwrap();
    assert_eq!((db, tid, collection.as_str()), (1025, 7, "1025/orders"));
    assert_eq!(database_id_from_qualified(&collection).unwrap(), db);
    let (db, tid, collection) = parse_scoped_snapshot_key("0:7:orders").unwrap();
    assert_eq!((db, tid, collection.as_str()), (0, 7, "orders"));
    assert_eq!(database_id_from_qualified(&collection).unwrap(), db);
}

/// A `/` after a non-numeric prefix names no database and fails.
#[test]
fn a_non_numeric_qualifier_is_refused() {
    assert!(matches!(
        database_id_from_qualified("abc/orders"),
        Err(crate::Error::Serialization { .. })
    ));
}

/// A two-part `"{tid}:{collection}"` key and a bare key fail to parse.
#[test]
fn an_old_shape_key_is_refused() {
    for key in ["7:orders", "orders", "3:emb"] {
        assert!(
            matches!(
                parse_scoped_snapshot_key(key),
                Err(crate::Error::Serialization { .. })
            ),
            "scoped key '{key}' must be refused"
        );
        assert!(
            matches!(
                parse_vector_snapshot_key(key),
                Err(crate::Error::Serialization { .. })
            ),
            "vector key '{key}' must be refused"
        );
    }
}

/// A non-numeric id or an empty collection fails to parse.
#[test]
fn a_malformed_three_part_key_is_refused() {
    for key in ["x:7:orders", "0:y:orders", "0:7:"] {
        assert!(
            parse_scoped_snapshot_key(key).is_err(),
            "key '{key}' must be refused"
        );
    }
}
