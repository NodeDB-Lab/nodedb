// SPDX-License-Identifier: BUSL-1.1

use nodedb_array::types::ArrayId;
use nodedb_types::columnar::StrictSchema;
use nodedb_types::{CollectionType, Hlc, PrimaryEngine};
use tempfile::TempDir;

use super::*;
use crate::control::array_catalog::ArrayCatalogEntry;
use crate::control::security::catalog::trigger_types::{
    TriggerEvents, TriggerGranularity, TriggerSecurity,
};
use crate::control::trigger::batch::classify::classify_trigger_body;

const TENANT: TenantId = TenantId::new(1);

const TIMINGS: [TriggerTiming; 3] = [
    TriggerTiming::Before,
    TriggerTiming::InsteadOf,
    TriggerTiming::After,
];

const MODES: [TriggerExecutionMode; 3] = [
    TriggerExecutionMode::Async,
    TriggerExecutionMode::Sync,
    TriggerExecutionMode::Deferred,
];

fn catalog() -> (SystemCatalog, TempDir) {
    let dir = TempDir::new().unwrap();
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (catalog, dir)
}

fn schema() -> StrictSchema {
    StrictSchema {
        columns: Vec::new(),
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    }
}

fn put(catalog: &SystemCatalog, name: &str, collection_type: CollectionType) {
    let mut collection = StoredCollection::new(TENANT.as_u64(), name, "owner");
    collection.collection_type = collection_type;
    collection.incarnation = Hlc::new(1, 0);
    catalog
        .put_collection(DatabaseId::DEFAULT, &collection)
        .unwrap();
}

fn check(
    catalog: &SystemCatalog,
    collection: &str,
    timing: TriggerTiming,
    mode: TriggerExecutionMode,
) -> Result<(), DdlError> {
    check_trigger_target(
        catalog,
        DatabaseId::DEFAULT,
        TENANT,
        "t",
        collection,
        timing,
        mode,
    )
}

/// Every timing and mode on `collection` passes exactly when `accepted` says
/// so, and each refusal is `0A000` naming the collection and engine.
fn assert_matrix(
    catalog: &SystemCatalog,
    collection: &str,
    engine: &str,
    accepted: impl Fn(TriggerTiming, TriggerExecutionMode) -> bool,
) {
    for timing in TIMINGS {
        for mode in MODES {
            let result = check(catalog, collection, timing, mode);
            if accepted(timing, mode) {
                assert!(result.is_ok(), "{engine} {timing:?} {mode:?}: {result:?}");
                continue;
            }
            let error = result.expect_err("the trigger must be refused");
            assert_eq!(error.sqlstate, "0A000", "{engine} {timing:?} {mode:?}");
            for part in [
                format!("'{collection}'"),
                format!("engine {engine}"),
                form_of(timing, mode),
            ] {
                assert!(error.message.contains(&part), "{part}: {}", error.message);
            }
        }
    }
}

#[test]
fn document_collections_accept_every_trigger() {
    let (catalog, _dir) = catalog();
    put(&catalog, "schemaless", CollectionType::document());
    put(&catalog, "strict", CollectionType::strict(schema()));

    assert_matrix(&catalog, "schemaless", "document_schemaless", |_, _| true);
    assert_matrix(&catalog, "strict", "document_strict", |_, _| true);
}

#[test]
fn event_only_engines_accept_after_async_alone() {
    let (catalog, _dir) = catalog();
    put(&catalog, "col", CollectionType::columnar());
    put(&catalog, "ts", CollectionType::timeseries("ts", "1d"));
    put(&catalog, "sp", CollectionType::spatial("geom"));
    put(&catalog, "kv", CollectionType::kv(schema()));

    for (collection, engine) in [
        ("col", "columnar"),
        ("ts", "timeseries"),
        ("sp", "spatial"),
        ("kv", "kv"),
        (GRAPH_LABEL_STREAM, "graph node-label stream"),
    ] {
        assert_matrix(&catalog, collection, engine, |timing, mode| {
            timing == TriggerTiming::After && mode == TriggerExecutionMode::Async
        });
    }
}

#[test]
fn vector_primary_collections_and_arrays_accept_no_trigger() {
    let (catalog, _dir) = catalog();
    let mut vector = StoredCollection::new(TENANT.as_u64(), "vec", "owner");
    vector.primary = PrimaryEngine::Vector;
    vector.incarnation = Hlc::new(1, 0);
    catalog
        .put_collection(DatabaseId::DEFAULT, &vector)
        .unwrap();
    catalog
        .put_array(&ArrayCatalogEntry {
            array_id: ArrayId::in_database(TENANT, DatabaseId::DEFAULT, "grid"),
            name: "grid".into(),
            schema_msgpack: vec![0x80],
            schema_hash: 1,
            created_at_ms: 1,
            prefix_bits: 8,
            audit_retain_ms: None,
            minimum_audit_retain_ms: None,
            modification_hlc: Hlc::ZERO,
            incarnation: Hlc::ZERO,
        })
        .unwrap();

    assert_matrix(&catalog, "vec", "vector", |_, _| false);
    assert_matrix(&catalog, "grid", "array", |_, _| false);
}

#[test]
fn a_missing_or_dropped_collection_is_undefined() {
    let (catalog, _dir) = catalog();
    let mut dropped = StoredCollection::new(TENANT.as_u64(), "dropped", "owner");
    dropped.is_active = false;
    dropped.incarnation = Hlc::new(1, 0);
    catalog
        .put_collection(DatabaseId::DEFAULT, &dropped)
        .unwrap();

    for collection in ["missing", "dropped"] {
        let error = check(
            &catalog,
            collection,
            TriggerTiming::After,
            TriggerExecutionMode::Async,
        )
        .expect_err("the trigger must be refused");
        assert_eq!(error.sqlstate, "42P01", "{collection}");
        assert!(error.message.contains(collection), "{}", error.message);
    }
}

fn put_trigger(
    catalog: &SystemCatalog,
    name: &str,
    collection: &str,
    timing: TriggerTiming,
    mode: TriggerExecutionMode,
    enabled: bool,
) {
    let body_sql = "BEGIN RETURN; END";
    catalog
        .put_trigger(&StoredTrigger {
            tenant_id: TENANT.as_u64(),
            database_id: DatabaseId::DEFAULT,
            name: name.into(),
            collection: collection.into(),
            timing,
            events: TriggerEvents {
                on_insert: true,
                on_update: false,
                on_delete: false,
            },
            granularity: TriggerGranularity::Row,
            when_condition: None,
            body_sql: body_sql.into(),
            priority: 0,
            enabled,
            execution_mode: mode,
            security: TriggerSecurity::Definer,
            batch_mode: classify_trigger_body(body_sql),
            owner: "owner".into(),
            created_at: 1,
            descriptor_version: 0,
            modification_hlc: Hlc::ZERO,
        })
        .unwrap();
}

#[test]
fn a_conversion_refuses_to_strand_a_trigger() {
    let (catalog, _dir) = catalog();
    let convert = |target: &CollectionType| {
        check_conversion_keeps_triggers(&catalog, DatabaseId::DEFAULT, TENANT, "docs", target)
    };
    let kv = CollectionType::kv(schema());
    put_trigger(
        &catalog,
        "keeps",
        "docs",
        TriggerTiming::After,
        TriggerExecutionMode::Async,
        true,
    );
    put_trigger(
        &catalog,
        "elsewhere",
        "other",
        TriggerTiming::Before,
        TriggerExecutionMode::Async,
        true,
    );
    assert!(convert(&kv).is_ok());

    put_trigger(
        &catalog,
        "stranded",
        "docs",
        TriggerTiming::Before,
        TriggerExecutionMode::Async,
        false,
    );
    let error = convert(&kv).expect_err("kv does not fire a BEFORE trigger");
    assert_eq!(error.sqlstate, "2BP01");
    assert!(
        error.message.contains("stranded (BEFORE)"),
        "{}",
        error.message
    );
    assert!(!error.message.contains("keeps"), "{}", error.message);
    assert!(!error.message.contains("elsewhere"), "{}", error.message);

    assert!(convert(&CollectionType::strict(schema())).is_ok());
}
