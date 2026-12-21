use nodedb_types::CollectionType;

use super::*;
use crate::control::security::catalog::types::StoredCollection;

fn open_catalog() -> (tempfile::TempDir, SystemCatalog) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (dir, cat)
}

fn make_coll(tenant_id: u64, name: &str) -> StoredCollection {
    let mut c = StoredCollection::stamped_for_test(tenant_id, name, "admin");
    c.collection_type = CollectionType::document();
    c
}

#[test]
fn put_get_roundtrip() {
    let (_dir, cat) = open_catalog();
    let coll = make_coll(1, "users");
    cat.put_collection(DatabaseId::DEFAULT, &coll).unwrap();
    let fetched = cat.get_collection(DatabaseId::DEFAULT, 1, "users").unwrap();
    assert!(fetched.is_some());
    assert_eq!(fetched.unwrap().name, "users");
}

fn with_event(tenant_id: u64, name: &str) -> StoredCollection {
    let mut c = make_coll(tenant_id, name);
    c.event_defs = vec![super::super::collection_constraints::EventDefinition {
        name: "ev".into(),
        collection: name.into(),
        when_condition: "INSERT".into(),
        then_action: "SELECT 1".into(),
    }];
    c
}

#[test]
fn committed_writes_keep_the_event_index_in_step() {
    let (_dir, cat) = open_catalog();
    let db = DatabaseId::DEFAULT;
    cat.put_collection(db, &with_event(1, "orders")).unwrap();
    assert_eq!(
        cat.event_definitions(db, 1, "orders").map(|d| d.len()),
        Some(1)
    );

    cat.put_collection(db, &make_coll(1, "orders")).unwrap();
    assert!(cat.event_definitions(db, 1, "orders").is_none());

    cat.put_collection(db, &with_event(1, "orders")).unwrap();
    assert!(cat.delete_collection(db, 1, "orders").unwrap());
    assert!(cat.event_definitions(db, 1, "orders").is_none());
}

#[test]
fn a_skipped_insert_leaves_the_event_index_unchanged() {
    let (_dir, cat) = open_catalog();
    let db = DatabaseId::DEFAULT;
    cat.put_collection(db, &make_coll(1, "orders")).unwrap();
    assert!(
        !cat.put_collection_if_absent(db, &with_event(1, "orders"))
            .unwrap()
    );
    assert!(cat.event_definitions(db, 1, "orders").is_none());
}

#[test]
fn a_failed_write_leaves_the_event_index_unchanged() {
    let (_dir, cat) = open_catalog();
    let db = DatabaseId::DEFAULT;
    cat.fail_next_collection_write_for_test();
    assert!(cat.put_collection(db, &with_event(1, "orders")).is_err());
    assert!(cat.event_definitions(db, 1, "orders").is_none());
}

#[test]
fn reopening_the_catalog_loads_the_event_index() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("system.redb");
    {
        let cat = SystemCatalog::open(&path).unwrap();
        cat.put_collection(DatabaseId::DEFAULT, &with_event(1, "orders"))
            .unwrap();
    }
    let cat = SystemCatalog::open(&path).unwrap();
    assert_eq!(
        cat.event_definitions(DatabaseId::DEFAULT, 1, "orders")
            .map(|d| d.len()),
        Some(1)
    );
}

#[test]
fn missing_returns_none() {
    let (_dir, cat) = open_catalog();
    assert!(
        cat.get_collection(DatabaseId::DEFAULT, 1, "ghost")
            .unwrap()
            .is_none()
    );
}

#[test]
fn delete_is_idempotent() {
    let (_dir, cat) = open_catalog();
    cat.put_collection(DatabaseId::DEFAULT, &make_coll(1, "users"))
        .unwrap();
    assert!(
        cat.delete_collection(DatabaseId::DEFAULT, 1, "users")
            .unwrap()
    );
    assert!(
        !cat.delete_collection(DatabaseId::DEFAULT, 1, "users")
            .unwrap()
    );
}

#[test]
fn merge_inferred_fields_unions_disjoint_updates_without_reordering() {
    let mut coll = make_coll(1, "metrics");
    coll.fields = vec![("existing".to_owned(), "VARCHAR".to_owned())];

    assert!(merge_inferred_fields(
        &mut coll,
        None,
        &[("first".to_owned(), "BIGINT".to_owned())]
    ));
    assert!(merge_inferred_fields(
        &mut coll,
        None,
        &[("second".to_owned(), "FLOAT".to_owned())]
    ));
    // A known name never re-types an existing column, and reports no change.
    assert!(!merge_inferred_fields(
        &mut coll,
        None,
        &[("first".to_owned(), "BOOLEAN".to_owned())]
    ));

    assert_eq!(
        coll.fields,
        vec![
            ("existing".to_owned(), "VARCHAR".to_owned()),
            ("first".to_owned(), "BIGINT".to_owned()),
            ("second".to_owned(), "FLOAT".to_owned()),
        ]
    );
}

fn ilp_time_column() -> (String, String) {
    ("timestamp".to_owned(), "TIMESTAMP".to_owned())
}

/// A collection declared with `ts BIGINT TIME_KEY` stores the ILP line
/// time in `ts`. The inferred `timestamp` column must not reach its
/// projection, or every flush proposes a new descriptor version.
#[test]
fn merge_skips_the_inferred_time_column_for_a_declared_time_key() {
    let mut coll = make_coll(1, "crash_ilp_ts_bulk");
    coll.collection_type = CollectionType::timeseries("ts", "1h");
    coll.fields = vec![
        ("ts".to_owned(), "BIGINT TIME_KEY".to_owned()),
        ("value".to_owned(), "BIGINT".to_owned()),
    ];

    assert!(
        !merge_inferred_fields(
            &mut coll,
            Some(&ilp_time_column()),
            &[("value".to_owned(), "BIGINT".to_owned())]
        ),
        "an ILP batch carrying only declared fields changes nothing"
    );
    assert!(
        merge_inferred_fields(
            &mut coll,
            Some(&ilp_time_column()),
            &[
                ("host".to_owned(), "VARCHAR".to_owned()),
                ("value".to_owned(), "BIGINT".to_owned()),
                ("load".to_owned(), "FLOAT".to_owned()),
            ]
        ),
        "a new tag and a new field still reach the projection"
    );
    assert_eq!(
        coll.fields,
        vec![
            ("ts".to_owned(), "BIGINT TIME_KEY".to_owned()),
            ("value".to_owned(), "BIGINT".to_owned()),
            ("host".to_owned(), "VARCHAR".to_owned()),
            ("load".to_owned(), "FLOAT".to_owned()),
        ]
    );
}

/// A field literally called `timestamp` is a field, not the line time.
/// It reaches the projection of a collection with a declared time key.
#[test]
fn merge_keeps_a_field_named_timestamp_for_a_declared_time_key() {
    let mut coll = make_coll(1, "metrics");
    coll.collection_type = CollectionType::timeseries("ts", "1h");
    coll.fields = vec![("ts".to_owned(), "TIMESTAMP".to_owned())];

    assert!(merge_inferred_fields(
        &mut coll,
        Some(&ilp_time_column()),
        &[("timestamp".to_owned(), "BIGINT".to_owned())]
    ));
    assert_eq!(
        coll.fields,
        vec![
            ("ts".to_owned(), "TIMESTAMP".to_owned()),
            ("timestamp".to_owned(), "BIGINT".to_owned()),
        ]
    );
}

/// With no declared time key among its fields, the Data Plane infers the
/// schema and stores the line time under the inferred name. The
/// projection follows it.
#[test]
fn merge_adds_the_inferred_time_column_without_a_declared_time_key() {
    let mut undeclared = make_coll(1, "events");
    assert!(merge_inferred_fields(
        &mut undeclared,
        Some(&ilp_time_column()),
        &[("value".to_owned(), "FLOAT".to_owned())]
    ));
    assert_eq!(
        undeclared.fields,
        vec![ilp_time_column(), ("value".to_owned(), "FLOAT".to_owned())]
    );

    // A time key absent from the field list resolves no declaration, so
    // the Data Plane infers here too.
    let mut unresolved = make_coll(1, "cpu");
    unresolved.collection_type = CollectionType::timeseries("ts", "1h");
    assert!(merge_inferred_fields(
        &mut unresolved,
        Some(&ilp_time_column()),
        &[]
    ));
    assert_eq!(unresolved.fields, vec![ilp_time_column()]);
}

#[test]
fn merge_inferred_fields_adds_bitemporal_reserved_fields_once() {
    let mut coll = make_coll(1, "audit");
    coll.bitemporal = true;
    coll.fields = vec![(TS_SYSTEM.to_owned(), "BIGINT".to_owned())];

    assert!(merge_inferred_fields(
        &mut coll,
        None,
        &[("value".to_owned(), "FLOAT".to_owned())]
    ));
    assert!(!merge_inferred_fields(&mut coll, None, &[]));
    for reserved in [TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL] {
        assert_eq!(
            coll.fields
                .iter()
                .filter(|(field, _)| field == reserved)
                .count(),
            1
        );
    }
}

#[test]
fn merge_inferred_fields_normalizes_bitemporal_reserved_types_and_duplicates() {
    let mut coll = make_coll(1, "audit-normalized");
    coll.bitemporal = true;
    coll.fields = vec![
        (TS_SYSTEM.to_owned(), "VARCHAR".to_owned()),
        (TS_SYSTEM.to_owned(), "FLOAT".to_owned()),
        ("value".to_owned(), "FLOAT".to_owned()),
    ];

    assert!(merge_inferred_fields(
        &mut coll,
        None,
        &[
            (TS_VALID_FROM.to_owned(), "VARCHAR".to_owned()),
            (TS_VALID_UNTIL.to_owned(), "BOOLEAN".to_owned()),
        ]
    ));

    for reserved in [TS_SYSTEM, TS_VALID_FROM, TS_VALID_UNTIL] {
        assert_eq!(
            coll.fields
                .iter()
                .filter(|(field, _)| field == reserved)
                .count(),
            1
        );
        assert_eq!(
            coll.fields.iter().find(|(field, _)| field == reserved),
            Some(&(reserved.to_owned(), "BIGINT".to_owned()))
        );
    }
}

#[test]
fn load_for_tenant_filters_correctly() {
    let (_dir, cat) = open_catalog();
    cat.put_collection(DatabaseId::DEFAULT, &make_coll(1, "a"))
        .unwrap();
    cat.put_collection(DatabaseId::DEFAULT, &make_coll(1, "b"))
        .unwrap();
    cat.put_collection(DatabaseId::DEFAULT, &make_coll(2, "c"))
        .unwrap();
    let t1 = cat
        .load_collections_for_tenant(DatabaseId::DEFAULT, 1)
        .unwrap();
    assert_eq!(t1.len(), 2);
    let t2 = cat
        .load_collections_for_tenant(DatabaseId::DEFAULT, 2)
        .unwrap();
    assert_eq!(t2.len(), 1);
}
