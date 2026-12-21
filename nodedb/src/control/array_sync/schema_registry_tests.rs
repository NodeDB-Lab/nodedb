use super::*;

fn test_registry(path: &std::path::Path) -> OriginSchemaRegistry {
    let database = Arc::new(Database::create(path).expect("create redb database"));
    let replica_id = ReplicaId::new(7);
    OriginSchemaRegistry::open(
        database,
        replica_id,
        Arc::new(HlcGenerator::new(replica_id)),
    )
    .expect("open registry")
}

fn empty_snapshot() -> Vec<u8> {
    SchemaDoc::new(ReplicaId::new(1))
        .export_snapshot()
        .expect("export empty schema snapshot")
}

fn hlc(logical: u16) -> Hlc {
    Hlc::new(1, logical, ReplicaId::new(1)).expect("valid HLC")
}

#[test]
fn same_array_name_is_isolated_by_database() {
    let directory = tempfile::tempdir().expect("tempdir");
    let registry = test_registry(&directory.path().join("schemas.redb"));
    let snapshot = empty_snapshot();
    let database_id = DatabaseId::new(10);

    registry
        .import_snapshot_replicated_in_database(database_id, 1, "events", &snapshot, hlc(1))
        .expect("persist first tenant schema");
    registry
        .import_snapshot_replicated_in_database(database_id, 2, "events", &snapshot, hlc(2))
        .expect("persist second tenant schema");

    assert_eq!(
        registry.schema_hlc_in_database(database_id, 1, "events"),
        Some(hlc(1))
    );
    assert_eq!(
        registry.schema_hlc_in_database(database_id, 2, "events"),
        Some(hlc(2))
    );
    assert_eq!(registry.schema_hlc("events"), None);
}

#[test]
fn schemas_persist_across_reopen() {
    let directory = tempfile::tempdir().expect("tempdir");
    let path = directory.path().join("schemas.redb");
    let snapshot = empty_snapshot();
    let database = Arc::new(Database::create(&path).expect("create redb database"));
    let replica_id = ReplicaId::new(7);
    let registry = OriginSchemaRegistry::open(
        Arc::clone(&database),
        replica_id,
        Arc::new(HlcGenerator::new(replica_id)),
    )
    .expect("open registry");
    registry
        .import_snapshot_replicated_in_database(DatabaseId::new(9), 0, "events", &snapshot, hlc(4))
        .expect("persist schema");
    drop(registry);

    let reopened = OriginSchemaRegistry::open(
        database,
        replica_id,
        Arc::new(HlcGenerator::new(replica_id)),
    )
    .expect("reopen registry");
    assert_eq!(
        reopened.schema_hlc_in_database(DatabaseId::new(9), 0, "events"),
        Some(hlc(4))
    );
}
