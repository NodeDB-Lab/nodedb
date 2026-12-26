use super::*;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

fn put(database_id: u64, tenant_id: u64, name: &str) -> CatalogEntry {
    CatalogEntry::PutSequence(Box::new(StoredSequence::new(
        database_id,
        tenant_id,
        name.to_owned(),
        "alice".into(),
    )))
}

#[tokio::test]
async fn shared_map_miss_falls_back_to_a_buffered_create() {
    let registry = SequenceRegistry::new();
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put(4, 1, "orders_seq")));

        assert!(registry.exists(4, 1, "orders_seq"));
        assert_eq!(
            registry.get_def(4, 1, "orders_seq").map(|d| d.name),
            Some("orders_seq".to_owned())
        );
        assert_eq!(registry.nextval(4, 1, "orders_seq").unwrap(), 1);
        assert_eq!(registry.nextval(4, 1, "orders_seq").unwrap(), 2);
        assert_eq!(registry.node_current_value(4, 1, "orders_seq").unwrap(), 2);
        assert_eq!(registry.setval(4, 1, "orders_seq", 10).unwrap(), 10);
        assert_eq!(registry.node_current_value(4, 1, "orders_seq").unwrap(), 10);
    })
    .await;
}

#[tokio::test]
async fn shared_map_entry_wins_over_a_buffered_create_of_the_same_name() {
    let registry = SequenceRegistry::new();
    registry
        .create(StoredSequence::new(
            4,
            1,
            "orders_seq".into(),
            "alice".into(),
        ))
        .unwrap();
    registry.nextval(4, 1, "orders_seq").unwrap(); // advances the shared handle to 1

    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert!(ddl_buffer::try_buffer(put(4, 1, "orders_seq")));
        // The shared (committed) handle already has this name, so the
        // buffered fallback must never shadow it with a fresh counter.
        assert_eq!(registry.nextval(4, 1, "orders_seq").unwrap(), 2);
    })
    .await;
}

/// One name, two databases, one tenant: each database gets its own
/// counter. Drop the `database_id` segment from the key and this fails.
#[test]
fn two_databases_hold_separate_counters_for_one_name() {
    let registry = SequenceRegistry::new();
    registry
        .create(StoredSequence::new(1, 7, "order_id".into(), "alice".into()))
        .unwrap();
    registry
        .create(StoredSequence::new(2, 7, "order_id".into(), "alice".into()))
        .unwrap();

    assert_eq!(registry.nextval(1, 7, "order_id").unwrap(), 1);
    assert_eq!(registry.nextval(1, 7, "order_id").unwrap(), 2);
    assert_eq!(
        registry.nextval(2, 7, "order_id").unwrap(),
        1,
        "the second database starts its own count"
    );

    assert_eq!(registry.list(1, 7).len(), 1);
    assert_eq!(registry.list(2, 7).len(), 1);

    registry.remove(1, 7, "order_id").unwrap();
    assert!(!registry.exists(1, 7, "order_id"));
    assert!(registry.exists(2, 7, "order_id"));
}

#[tokio::test]
async fn no_buffer_and_no_shared_entry_is_not_found() {
    let registry = SequenceRegistry::new();
    conn_scope::scoped(async {
        assert!(!registry.exists(4, 1, "ghost_seq"));
        assert!(registry.get_def(4, 1, "ghost_seq").is_none());
        assert!(matches!(
            registry.nextval(4, 1, "ghost_seq"),
            Err(SequenceError::NotFound { .. })
        ));
    })
    .await;
}

#[test]
fn load_from_catalog_propagates_state_read_error_instead_of_resetting() {
    let dir = tempfile::tempdir().expect("tempdir");
    let catalog = SystemCatalog::open(&dir.path().join("seq-load.redb")).expect("catalog");
    let def = StoredSequence::new(0, 1, "invoice_seq".into(), "alice".into());
    catalog.put_sequence(&def).expect("put sequence");
    catalog
        .put_sequence_state(&SequenceState {
            database_id: 0,
            tenant_id: 1,
            name: "invoice_seq".into(),
            current_value: 42,
            is_called: true,
            epoch: 1,
            period_key: String::new(),
            reservation: None,
        })
        .expect("put sequence state");

    let ok_registry = SequenceRegistry::new();
    ok_registry
        .load_from_catalog(&catalog)
        .expect("valid sequence state loads");
    assert_eq!(ok_registry.nextval(0, 1, "invoice_seq").unwrap(), 43);

    catalog.put_corrupt_sequence_state_for_test(0, 1, "invoice_seq", &[0xFF, 0x00, 0xFE]);

    let failing_registry = SequenceRegistry::new();
    let err = failing_registry
        .load_from_catalog(&catalog)
        .expect_err("corrupt sequence state must return error instead of resetting to start");
    assert!(matches!(err, crate::Error::Storage { .. }), "{err:?}");
    assert!(
        !failing_registry.exists(0, 1, "invoice_seq"),
        "failed catalog load must not install a reset sequence counter"
    );
}

/// `ALTER SEQUENCE ... FORMAT` changes the definition a node uses, and the
/// counter goes on.
#[tokio::test]
async fn a_redefined_sequence_keeps_its_counter() {
    let registry = SequenceRegistry::new();
    let mut def = StoredSequence::new(4, 1, "inv_seq".into(), "alice".into());
    assert!(!registry.redefine(&def), "nothing is registered yet");
    registry.create(def.clone()).unwrap();
    registry.nextval(4, 1, "inv_seq").unwrap();
    registry.nextval(4, 1, "inv_seq").unwrap();

    def.format_template =
        Some(crate::control::sequence::format::parse_format_template("INV-{SEQ}").unwrap());
    assert!(registry.redefine(&def));

    let shown = registry.get_def(4, 1, "inv_seq").expect("definition");
    assert!(shown.format_template.is_some());
    assert_eq!(registry.nextval(4, 1, "inv_seq").unwrap(), 3);
}

/// A restart follows ownership, not the sequence's name.
#[test]
fn a_restart_touches_only_the_sequences_the_collection_owns() {
    let registry = SequenceRegistry::new();
    let owned = |name: &str, collection: &str| {
        let mut def = StoredSequence::new(0, 1, name.into(), "alice".into());
        def.owned_by_collection = Some(collection.into());
        def
    };
    registry
        .create(owned("orders_archive_id_seq", "orders"))
        .unwrap();
    registry
        .create(owned("orders_archive_no_seq", "orders_archive"))
        .unwrap();
    for name in ["orders_archive_id_seq", "orders_archive_no_seq"] {
        registry.nextval(0, 1, name).unwrap();
    }

    registry
        .restart_sequences_for_collection(0, 1, "orders")
        .unwrap();

    assert_eq!(registry.nextval(0, 1, "orders_archive_id_seq").unwrap(), 1);
    assert_eq!(registry.nextval(0, 1, "orders_archive_no_seq").unwrap(), 2);
}
