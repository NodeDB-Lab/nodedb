use std::sync::Arc;

use super::*;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::descriptor_stamp::stamp;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::credential::CredentialStore;
use nodedb_types::HlcClock;

fn open() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open"));
    (store, tmp)
}

/// Stamp and write a put of `row`, as the metadata applier does.
fn put(catalog: &SystemCatalog, clock: &HlcClock, row: StoredCollection) -> StoredCollection {
    let CatalogEntry::PutCollection(stamped) =
        stamp(CatalogEntry::PutCollection(Box::new(row)), clock, catalog).expect("stamp")
    else {
        panic!("a collection put stamps as a collection put");
    };
    catalog
        .put_collection(DatabaseId::DEFAULT, &stamped)
        .expect("write the row");
    *stamped
}

fn naming(incarnation: Hlc) -> Vec<CollectionIncarnation> {
    vec![CollectionIncarnation {
        collection: "orders".into(),
        incarnation,
        kind: IncarnationKind::Collection,
    }]
}

/// A write planned against a purged incarnation never lands on a
/// same-name recreate, with no WAL tombstone left to fence it. A redo
/// entry names its collections the same way and is refused alike. An
/// ALTER keeps the incarnation, so a write planned before it applies.
#[test]
fn a_stale_write_never_lands_on_a_recreated_collection() {
    let (store, _tmp) = open();
    let catalog = store.catalog();
    let clock = HlcClock::new();

    let first = put(catalog, &clock, StoredCollection::new(1, "orders", "admin"));
    assert_ne!(
        first.incarnation,
        Hlc::ZERO,
        "a create names an incarnation"
    );
    let stale = naming(first.incarnation);
    assert!(
        applies(
            catalog,
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &stale
        )
        .expect("route")
    );

    let altered = put(catalog, &clock, first.clone());
    assert_eq!(altered.incarnation, first.incarnation, "ALTER keeps it");
    assert!(
        applies(
            catalog,
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &stale
        )
        .expect("route")
    );

    // Purge, with the tombstone already collected: only the row goes.
    catalog
        .delete_collection(DatabaseId::DEFAULT, 1, "orders")
        .expect("purge the row");
    assert!(
        !applies(
            catalog,
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &stale
        )
        .expect("route")
    );

    let recreated = put(catalog, &clock, StoredCollection::new(1, "orders", "admin"));
    assert_ne!(recreated.incarnation, first.incarnation);
    assert!(
        !applies(
            catalog,
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &stale
        )
        .expect("route"),
        "the stale write is superseded"
    );

    // A redo entry that writes the collection among others routes on every
    // collection it names.
    let redo = |incarnation: Hlc| {
        vec![
            CollectionIncarnation {
                collection: "orders".into(),
                incarnation,
                kind: IncarnationKind::Collection,
            },
            CollectionIncarnation {
                collection: "ledger".into(),
                incarnation: Hlc::ZERO,
                kind: IncarnationKind::Collection,
            },
        ]
    };
    assert!(
        !applies(
            catalog,
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &redo(first.incarnation)
        )
        .expect("route"),
        "the stale redo entry is superseded"
    );
    assert!(
        applies(
            catalog,
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &redo(recreated.incarnation)
        )
        .expect("route")
    );
}

#[test]
fn an_unstamped_write_applies_by_key() {
    let (store, _tmp) = open();
    assert!(
        applies(
            store.catalog(),
            &ArrayCatalog::new(),
            1,
            DatabaseId::DEFAULT,
            &naming(Hlc::ZERO)
        )
        .expect("route")
    );
}

/// A restored array names itself by the array catalog. It applies while
/// the array holds the planned incarnation, whatever a same-name
/// collection holds, and is superseded once the array is recreated.
#[test]
fn an_array_routes_by_its_own_incarnation() {
    let (store, _tmp) = open();
    let catalog = store.catalog();
    let clock = HlcClock::new();
    // A same-name collection with its own incarnation.
    put(catalog, &clock, StoredCollection::new(1, "grid", "admin"));

    let planned = Hlc::new(9_200, 0);
    let mirror = |incarnation: Hlc| {
        let mut mirror = ArrayCatalog::new();
        mirror
            .register(crate::control::array_catalog::ArrayCatalogEntry {
                array_id: nodedb_array::types::ArrayId::in_database(
                    TenantId::new(1),
                    DatabaseId::DEFAULT,
                    "grid",
                ),
                name: "grid".into(),
                schema_msgpack: vec![0x90],
                schema_hash: 7,
                created_at_ms: 0,
                prefix_bits: 8,
                audit_retain_ms: None,
                minimum_audit_retain_ms: None,
                modification_hlc: incarnation,
                incarnation,
            })
            .expect("register");
        mirror
    };
    let array = vec![CollectionIncarnation {
        collection: "grid".into(),
        incarnation: planned,
        kind: IncarnationKind::Array,
    }];
    assert!(
        applies(catalog, &mirror(planned), 1, DatabaseId::DEFAULT, &array).expect("route"),
        "the collection's incarnation does not decide the array's write"
    );
    assert!(
        !applies(
            catalog,
            &mirror(Hlc::new(9_300, 0)),
            1,
            DatabaseId::DEFAULT,
            &array
        )
        .expect("route"),
        "a recreated array supersedes the write"
    );
}
