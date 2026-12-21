use super::*;
use crate::control::security::catalog::procedure_types::{
    ParamDirection, ProcedureParam, ProcedureRoutability,
};
use crate::control::security::catalog::trigger_types::{
    TriggerBatchMode, TriggerEvents, TriggerExecutionMode, TriggerGranularity, TriggerSecurity,
    TriggerTiming,
};
use crate::control::security::catalog::{
    FunctionLanguage, FunctionSecurity, FunctionVolatility, StoredCollection, StoredFunction,
    StoredProcedure, StoredSequence, StoredTrigger,
};
use crate::control::security::credential::CredentialStore;
use nodedb_types::DatabaseId;
use std::sync::Arc;

fn make_catalog() -> (Arc<CredentialStore>, tempfile::TempDir) {
    let tmp = tempfile::tempdir().expect("tmpdir");
    let store = Arc::new(CredentialStore::open(&tmp.path().join("system.redb")).expect("open"));
    (store, tmp)
}

#[test]
fn stamp_on_create_assigns_version_one() {
    let (store, _tmp) = make_catalog();
    let clock = HlcClock::new();
    let catalog = store.catalog();
    let stored = StoredCollection::new(1, "orders", "tester");
    let entry = CatalogEntry::PutCollection(Box::new(stored));

    let stamped = stamp(entry, &clock, catalog).expect("stamp");
    let CatalogEntry::PutCollection(boxed) = stamped else {
        panic!("expected PutCollection");
    };
    assert_eq!(boxed.descriptor_version, 1);
    assert!(boxed.modification_hlc > nodedb_types::Hlc::ZERO);
}

#[test]
fn stamp_monotonic_across_updates() {
    let (store, _tmp) = make_catalog();
    let clock = HlcClock::new();
    let catalog = store.catalog();

    let mut prior_hlc = nodedb_types::Hlc::ZERO;
    for expected in 1u64..=5 {
        let stored = StoredCollection::new(1, "orders", "tester");
        let entry = CatalogEntry::PutCollection(Box::new(stored));
        let stamped = stamp(entry, &clock, catalog).expect("stamp");
        let CatalogEntry::PutCollection(boxed) = stamped else {
            panic!("expected PutCollection");
        };
        assert_eq!(boxed.descriptor_version, expected);
        assert!(boxed.modification_hlc > prior_hlc);
        prior_hlc = boxed.modification_hlc;
        // Persist so the next iteration reads this as prior.
        catalog
            .put_collection(DatabaseId::DEFAULT, &boxed)
            .expect("put_collection");
    }
}

#[test]
fn stamp_batch_advances_repeated_collection_mutations() {
    let (store, _tmp) = make_catalog();
    let clock = HlcClock::new();
    let entries = vec![
        CatalogEntry::PutCollection(Box::new(StoredCollection::new(1, "orders", "tester"))),
        CatalogEntry::PutCollection(Box::new(StoredCollection::new(1, "orders", "tester"))),
    ];
    let stamped = stamp_batch(entries, &clock, store.catalog()).expect("stamp batch");
    let CatalogEntry::PutCollection(first) = &stamped[0] else {
        panic!("expected first collection");
    };
    let CatalogEntry::PutCollection(second) = &stamped[1] else {
        panic!("expected second collection");
    };
    assert_eq!(first.descriptor_version, 1);
    assert_eq!(second.descriptor_version, 2);
}

/// Persist a collection at `version` so the next stamp reads it as prior.
fn seed_prior(catalog: &SystemCatalog, name: &str, version: u64) {
    let mut stored = StoredCollection::stamped_for_test(1, name, "tester");
    stored.descriptor_version = version;
    catalog
        .put_collection(DatabaseId::DEFAULT, &stored)
        .expect("put_collection");
}

fn function(database_id: DatabaseId) -> StoredFunction {
    StoredFunction {
        tenant_id: 1,
        database_id,
        name: "same_name".into(),
        parameters: vec![],
        return_type: "INT".into(),
        body_sql: "1".into(),
        compiled_body_sql: None,
        volatility: FunctionVolatility::Immutable,
        security: FunctionSecurity::Invoker,
        language: FunctionLanguage::Sql,
        wasm_hash: None,
        wasm_module: None,
        dependencies: vec![],
        wasm_fuel: 1_000_000,
        wasm_memory: 16 * 1024 * 1024,
        owner: "tester".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn procedure(database_id: DatabaseId) -> StoredProcedure {
    StoredProcedure {
        tenant_id: 1,
        database_id,
        name: "same_name".into(),
        parameters: vec![ProcedureParam {
            name: "input".into(),
            data_type: "INT".into(),
            direction: ParamDirection::In,
        }],
        body_sql: "BEGIN END".into(),
        max_iterations: 1_000_000,
        timeout_secs: 60,
        routability: ProcedureRoutability::MultiCollection,
        owner: "tester".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn trigger(database_id: DatabaseId) -> StoredTrigger {
    StoredTrigger {
        tenant_id: 1,
        database_id,
        name: "same_name".into(),
        collection: "orders".into(),
        timing: TriggerTiming::After,
        events: TriggerEvents {
            on_insert: true,
            on_update: false,
            on_delete: false,
        },
        granularity: TriggerGranularity::Row,
        when_condition: None,
        body_sql: "BEGIN END".into(),
        priority: 0,
        enabled: true,
        execution_mode: TriggerExecutionMode::Async,
        security: TriggerSecurity::Invoker,
        batch_mode: TriggerBatchMode::BatchSafe,
        owner: "tester".into(),
        created_at: 0,
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

#[test]
fn same_named_cross_database_routines_do_not_coalesce() {
    let database_a = DatabaseId::new(11);
    let database_b = DatabaseId::new(12);
    let pairs = [
        (
            CatalogEntry::PutFunction(Box::new(function(database_a))),
            CatalogEntry::PutFunction(Box::new(function(database_b))),
        ),
        (
            CatalogEntry::PutProcedure(Box::new(procedure(database_a))),
            CatalogEntry::PutProcedure(Box::new(procedure(database_b))),
        ),
        (
            CatalogEntry::PutTrigger(Box::new(trigger(database_a))),
            CatalogEntry::PutTrigger(Box::new(trigger(database_b))),
        ),
    ];

    for (first, second) in pairs {
        assert!(!same_descriptor(&first, &second));
    }
}

#[test]
fn stamp_batch_existing_if_absent_does_not_consume_a_version() {
    let (store, _tmp) = make_catalog();
    let clock = HlcClock::new();
    seed_prior(store.catalog(), "orders", 1);
    let mut announcement = StoredCollection::new(1, "orders", "remote");
    announcement.descriptor_version = 0;
    let update = StoredCollection::new(1, "orders", "updated");
    let stamped = stamp_batch(
        vec![
            CatalogEntry::PutCollectionIfAbsent(Box::new(announcement)),
            CatalogEntry::PutCollection(Box::new(update)),
        ],
        &clock,
        store.catalog(),
    )
    .expect("stamp batch");
    let CatalogEntry::PutCollectionIfAbsent(noop) = &stamped[0] else {
        panic!("expected create-only entry");
    };
    let CatalogEntry::PutCollection(update) = &stamped[1] else {
        panic!("expected real update");
    };
    assert_eq!(noop.descriptor_version, 1);
    assert_eq!(noop.owner, "tester");
    assert_eq!(update.descriptor_version, 2);
}

#[test]
fn stamp_batch_advances_repeated_sequence_mutations() {
    let (store, _tmp) = make_catalog();
    let clock = HlcClock::new();
    let sequence = StoredSequence::new(0, 1, "invoice_seq".into(), "tester".into());
    let stamped = stamp_batch(
        vec![
            CatalogEntry::PutSequence(Box::new(sequence.clone())),
            CatalogEntry::PutSequence(Box::new(sequence)),
        ],
        &clock,
        store.catalog(),
    )
    .expect("stamp batch");
    let CatalogEntry::PutSequence(first) = &stamped[0] else {
        panic!("expected first sequence");
    };
    let CatalogEntry::PutSequence(second) = &stamped[1] else {
        panic!("expected second sequence");
    };
    assert_eq!(first.descriptor_version, 1);
    assert_eq!(second.descriptor_version, 2);
}

/// A soft delete (`DeactivateCollection`) advances the descriptor version
/// and HLC the same way a `PutCollection` does. It mutates the row.
#[test]
fn stamp_advances_deactivate_collection_version_and_hlc() {
    let (store, _tmp) = make_catalog();
    let clock = HlcClock::new();
    let catalog = store.catalog();

    let stored = StoredCollection::new(1, "orders", "tester");
    let create = stamp(
        CatalogEntry::PutCollection(Box::new(stored)),
        &clock,
        catalog,
    )
    .expect("stamp");
    let CatalogEntry::PutCollection(created) = &create else {
        panic!("expected PutCollection");
    };
    let create_version = created.descriptor_version;
    let create_hlc = created.modification_hlc;
    catalog
        .put_collection(DatabaseId::DEFAULT, created)
        .expect("put_collection");

    let stamped = stamp(
        CatalogEntry::DeactivateCollection {
            database_id: 0,
            tenant_id: 1,
            name: "orders".into(),
            descriptor_version: 0,
            modification_hlc: nodedb_types::Hlc::ZERO,
        },
        &clock,
        catalog,
    )
    .expect("stamp");
    let CatalogEntry::DeactivateCollection {
        descriptor_version,
        modification_hlc,
        ..
    } = stamped
    else {
        panic!("expected DeactivateCollection");
    };
    assert_eq!(descriptor_version, create_version + 1);
    assert!(modification_hlc > create_hlc);
}
