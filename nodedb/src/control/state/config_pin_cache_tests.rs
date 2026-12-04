// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::control::security::catalog::{IndexKind, IndexRecordState, MaterializedSumDef};
use crate::control::server::shared::ddl::neutral::collection::register::build_doc_config_from_stored;
use nodedb_mem::EngineId;
use nodedb_physical::physical_plan::TextFieldSet;
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{CollectionType, TenantId};

fn key(name: &str) -> ConfigPinKey {
    ConfigPinKey {
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: name.into(),
    }
}

fn pin(cache: &ConfigPinCache, catalog: &SystemCatalog, name: &str) -> Arc<ConfigPin> {
    cache
        .config_pin(catalog, &key(name))
        .expect("pin")
        .expect("an active collection has a pin")
}

/// A pin's digest is the digest the core stores for the same
/// collection, and its wire bytes hash to it.
#[test]
fn a_pin_digest_equals_the_core_config_digest() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let mut coll = StoredCollection::stamped_for_test(1, "orders", "owner");
    coll.fields = vec![("sku".into(), "STRING".into())];
    coll.append_only = true;
    catalog
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put");
    let config = build_doc_config_from_stored(
        &catalog,
        TenantId::new(1),
        &coll,
        &stored_indexes(&coll),
        TextFieldSet::default(),
    )
    .expect("config");
    let pinned = pin(&ConfigPinCache::new(), &catalog, "orders");
    assert_ne!(config.digest, 0);
    assert_eq!(pinned.digest, config.digest);
    assert_eq!(
        pinned.digest,
        nodedb_physical::physical_plan::pin_digest(&pinned.wire)
    );
}

/// The cache answers the pin it holds while the catalog is unchanged,
/// and a fresh pin after a DDL that changes the config: an ALTER of the
/// collection, or a sum binding added on another collection.
#[test]
fn a_ddl_that_changes_the_config_gives_a_fresh_pin() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let cache = ConfigPinCache::new();
    let mut source = StoredCollection::stamped_for_test(1, "entries", "owner");
    let mut target = StoredCollection::stamped_for_test(1, "accounts", "owner");
    catalog
        .put_collection(DatabaseId::DEFAULT, &source)
        .expect("put");
    catalog
        .put_collection(DatabaseId::DEFAULT, &target)
        .expect("put");

    let first = pin(&cache, &catalog, "entries");
    assert!(Arc::ptr_eq(&first, &pin(&cache, &catalog, "entries")));

    target.materialized_sums.push(MaterializedSumDef {
        target_collection: target.name.clone(),
        target_column: "balance".into(),
        source_collection: source.name.clone(),
        join_column: "account_id".into(),
        value_expr: nodedb_query::expr::SqlExpr::Column("amount".into()),
    });
    catalog
        .put_collection(DatabaseId::DEFAULT, &target)
        .expect("put");
    let bound = pin(&cache, &catalog, "entries");
    assert_ne!(bound.digest, first.digest);

    source.append_only = true;
    catalog
        .put_collection(DatabaseId::DEFAULT, &source)
        .expect("put");
    let altered = pin(&cache, &catalog, "entries");
    assert_ne!(altered.digest, bound.digest);
}

#[test]
fn a_missing_or_dropped_collection_has_no_pin() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let cache = ConfigPinCache::new();
    assert!(
        cache
            .config_pin(&catalog, &key("ghost"))
            .expect("lookup")
            .is_none()
    );
    let mut coll = StoredCollection::stamped_for_test(1, "gone", "owner");
    coll.is_active = false;
    catalog
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put");
    assert!(
        cache
            .config_pin(&catalog, &key("gone"))
            .expect("lookup")
            .is_none()
    );
}

/// A RESTORE pin derives from the committed row, active or not. The
/// active pin of a dropped row stays `None`. A missing row has neither.
#[test]
fn a_restore_pin_derives_from_a_dropped_row() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let cache = ConfigPinCache::new();
    let mut coll = StoredCollection::stamped_for_test(1, "gone", "owner");
    coll.is_active = false;
    catalog
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put");
    assert!(
        cache
            .config_pin(&catalog, &key("gone"))
            .expect("lookup")
            .is_none()
    );
    let restored = cache
        .restore_pin(&catalog, &key("gone"))
        .expect("lookup")
        .expect("a dropped committed row has a restore pin");
    assert_eq!(
        restored.digest,
        nodedb_physical::physical_plan::pin_digest(&restored.wire)
    );
    assert!(
        cache
            .restore_pin(&catalog, &key("ghost"))
            .expect("lookup")
            .is_none()
    );
}

/// A KV collection's declared columns come from its typed schema, the
/// key column left out. A DDL that changes the schema gives fresh
/// columns. A missing collection declares none.
#[test]
fn kv_declared_columns_follow_the_committed_schema() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let cache = ConfigPinCache::new();
    let schema = |value: ColumnType| {
        StrictSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("v", value),
        ])
        .expect("schema")
    };
    let mut coll = StoredCollection::stamped_for_test(1, "counters", "owner");
    coll.collection_type = CollectionType::kv(schema(ColumnType::String));
    catalog
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put");
    let columns = |name: &str| {
        cache
            .kv_declared_columns(
                &catalog,
                TenantId::new(1),
                &QualifiedCollection::new(DatabaseId::DEFAULT, name),
            )
            .expect("lookup")
    };
    assert!(
        columns("counters")
            .columns("counters")
            .expect("resolved")
            .is_empty()
    );

    coll.collection_type = CollectionType::kv(schema(ColumnType::Int64));
    catalog
        .put_collection(DatabaseId::DEFAULT, &coll)
        .expect("put");
    let resolved = columns("counters");
    let declared = resolved.columns("counters").expect("resolved");
    assert_eq!(declared.len(), 1);
    assert_eq!(declared[0].name, "v");

    assert!(
        columns("ghost")
            .columns("ghost")
            .expect("resolved")
            .is_empty()
    );

    let other = QualifiedCollection::new(DatabaseId::new(5), "counters");
    assert!(
        cache
            .kv_declared_columns(&catalog, TenantId::new(1), &other)
            .expect("lookup")
            .columns(other.as_str())
            .expect("resolved")
            .is_empty()
    );
}

/// The CRS pin holds while the catalog shares its set, and changes once
/// a CRS is defined.
#[test]
fn a_crs_definition_gives_a_fresh_crs_pin() {
    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let cache = ConfigPinCache::new();
    let empty = cache.crs_pin(&catalog).expect("pin");
    assert!(Arc::ptr_eq(&empty, &cache.crs_pin(&catalog).expect("pin")));
    let srid = nodedb_crs::Srid::new(910_020).expect("srid");
    let def = nodedb_crs::parse_proj_string(srid, "user tm", "+proj=tmerc +lon_0=101 +ellps=GRS80")
        .expect("def");
    catalog.define_custom_crs(&def).expect("define");
    let defined = cache.crs_pin(&catalog).expect("pin");
    assert_ne!(defined.digest, empty.digest);
    assert_eq!(
        *defined,
        crs_pin_of(&catalog.custom_crs_set()).expect("pin")
    );
}

#[test]
fn collection_engines_tracks_mode_and_active_overlays() {
    use crate::control::security::catalog::StoredIndexRecord;

    let catalog = SystemCatalog::open_in_memory().expect("catalog");
    let cache = ConfigPinCache::new();
    let tid = TenantId::new(1);

    let mut strict = StoredCollection::stamped_for_test(1, "strict_docs", "owner");
    strict.collection_type = CollectionType::strict(
        StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)]).expect("schema"),
    );
    catalog
        .put_collection(DatabaseId::DEFAULT, &strict)
        .expect("put strict");

    let loose = StoredCollection::stamped_for_test(1, "loose_docs", "owner");
    catalog
        .put_collection(DatabaseId::DEFAULT, &loose)
        .expect("put loose");

    let strict_set = cache
        .collection_engines(&catalog, DatabaseId::DEFAULT, tid, "strict_docs")
        .expect("strict engines");
    assert_eq!(strict_set.doc_engine, Some(EngineId::DocumentStrict));
    assert!(!strict_set.has_fts);

    let loose_set = cache
        .collection_engines(&catalog, DatabaseId::DEFAULT, tid, "loose_docs")
        .expect("loose engines");
    assert_eq!(loose_set.doc_engine, Some(EngineId::DocumentSchemaless));

    // Adding an FTS index updates relations generation and refreshes cache.
    catalog
        .put_index_record(&StoredIndexRecord {
            name: "idx_strict_fts".into(),
            collection: "strict_docs".into(),
            database_id: 0,
            tenant_id: 1,
            kind: IndexKind::FullText,
            fields: vec!["title".into()],
            is_active: true,
            state: IndexRecordState::Ready,
            analyzer: None,
            fuzzy_default: Some(false),
        })
        .expect("put index record");
    // `put_index_record` bumps `relations_generation`, so the cache refreshes cleanly.
    let with_fts = cache
        .collection_engines(&catalog, DatabaseId::DEFAULT, tid, "strict_docs")
        .expect("strict engines after index");
    assert!(with_fts.has_fts);

    assert!(
        catalog
            .delete_index_record(0, 1, "idx_strict_fts")
            .expect("delete index")
    );
    let after_drop = cache
        .collection_engines(&catalog, DatabaseId::DEFAULT, tid, "strict_docs")
        .expect("strict engines after drop index");
    assert!(!after_drop.has_fts);
}
