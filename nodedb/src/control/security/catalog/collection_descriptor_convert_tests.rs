use nodedb_types::CollectionType;
use nodedb_types::collection_config::{PartitionStrategy, PrimaryEngine, VectorPrimaryConfig};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::kv::KvConfig;

use super::*;

fn assert_mapped_fields_match(stored: &StoredCollection, back: &StoredCollection) {
    assert_eq!(back.name, stored.name);
    assert_eq!(back.tenant_id, stored.tenant_id);
    assert_eq!(back.database_id, stored.database_id);
    assert_eq!(back.collection_type, stored.collection_type);
    assert_eq!(back.bitemporal, stored.bitemporal);
    assert_eq!(back.crdt, stored.crdt);
    assert_eq!(back.fields, stored.fields);
    assert_eq!(back.primary, stored.primary);
    assert_eq!(back.vector_primary, stored.vector_primary);
    assert_eq!(back.partition_strategy, stored.partition_strategy);
    assert_eq!(back.declared_primary_key, stored.declared_primary_key);
    assert_eq!(back.descriptor_version, stored.descriptor_version);
    assert_eq!(back.added_columns, stored.added_columns);
}

fn base_stored(name: &str, collection_type: CollectionType) -> StoredCollection {
    let mut stored = StoredCollection::new(7, name, "alice");
    stored.partition_strategy = PartitionStrategy::default_for_collection_type(&collection_type);
    stored.collection_type = collection_type;
    stored.bitemporal = true;
    stored.crdt = true;
    stored.declared_primary_key = vec!["id".to_string()];
    stored.descriptor_version = 5;
    stored
}

#[test]
fn document_schemaless_round_trips() {
    let stored = base_stored("users", CollectionType::document());
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

#[test]
fn document_strict_round_trips() {
    let schema = StrictSchema {
        columns: vec![
            ColumnDef::required("name", ColumnType::String),
            ColumnDef::nullable("bio", ColumnType::String),
        ],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let stored = base_stored("people", CollectionType::strict(schema));
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

#[test]
fn key_value_round_trips() {
    let schema = StrictSchema {
        columns: vec![ColumnDef::required("id", ColumnType::Int64).with_primary_key()],
        version: 1,
        dropped_columns: Vec::new(),
        bitemporal: false,
    };
    let stored = base_stored("sessions", CollectionType::kv(schema));
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
    // Sanity: the KvConfig payload itself survived intact.
    match (&stored.collection_type, &back.collection_type) {
        (CollectionType::KeyValue(a), CollectionType::KeyValue(b)) => {
            let a: &KvConfig = a;
            let b: &KvConfig = b;
            assert_eq!(a.schema, b.schema);
        }
        _ => panic!("expected KeyValue collection type"),
    }
}

#[test]
fn columnar_plain_round_trips() {
    let stored = base_stored("events", CollectionType::columnar());
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

/// A composite key crosses the descriptor as every key column, in order.
#[test]
fn composite_declared_key_round_trips() {
    let mut stored = base_stored("readings", CollectionType::columnar());
    stored.declared_primary_key = vec!["region".to_string(), "id".to_string()];
    let descriptor = CollectionDescriptor::from(&stored);
    assert_eq!(descriptor.declared_primary_key, vec!["region", "id"]);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

/// A column `ALTER ... ADD COLUMN` added crosses the descriptor with its
/// declared type, its schema version, and its backfill.
#[test]
fn an_added_column_round_trips_with_its_backfill() {
    let mut stored = base_stored("events", CollectionType::columnar());
    stored.fields = vec![
        ("id".to_string(), "INT PRIMARY KEY".to_string()),
        ("region".to_string(), "TEXT DEFAULT 'north'".to_string()),
    ];
    let mut region = ColumnDef::nullable("region", ColumnType::String);
    region.added_at_version = 2;
    region.backfill = Some(
        nodedb_types::columnar::ColumnBackfill::from_value(&nodedb_types::Value::String(
            "north".into(),
        ))
        .expect("encodes"),
    );
    stored.added_columns = vec![region];
    let descriptor = CollectionDescriptor::from(&stored);
    assert_eq!(descriptor.added_columns, stored.added_columns);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
    assert_eq!(back.columnar_schema_version(), 2);
}

#[test]
fn timeseries_round_trips() {
    let stored = base_stored("metrics", CollectionType::timeseries("ts", "1m"));
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

#[test]
fn spatial_round_trips() {
    let stored = base_stored("places", CollectionType::spatial("geom"));
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

#[test]
fn vector_primary_round_trips() {
    let mut stored = base_stored("embeddings", CollectionType::document());
    stored.primary = PrimaryEngine::Vector;
    stored.vector_primary = Some(VectorPrimaryConfig {
        vector_field: "emb".to_string(),
        dim: 768,
        ..VectorPrimaryConfig::default()
    });
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_mapped_fields_match(&stored, &back);
}

#[test]
fn bitemporal_flag_round_trips() {
    let mut stored = base_stored("audit_log", CollectionType::document());
    stored.bitemporal = true;
    let descriptor = CollectionDescriptor::from(&stored);
    assert!(descriptor.bitemporal);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert!(back.bitemporal);
}

#[test]
fn crdt_flag_round_trips() {
    let mut stored = base_stored("synced_docs", CollectionType::document());
    stored.crdt = true;
    let descriptor = CollectionDescriptor::from(&stored);
    assert!(descriptor.crdt);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert!(back.crdt);
}

#[test]
fn owner_assigned_on_receive() {
    let stored = base_stored("owned", CollectionType::document());
    assert_eq!(stored.owner, "alice");
    let descriptor = CollectionDescriptor::from(&stored);
    let back = stored_from_descriptor(&descriptor, "sync");
    assert_eq!(back.owner, "sync");
}
