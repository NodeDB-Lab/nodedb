use super::*;
use crate::types::DatabaseId;

const DEFAULT_TARGET: DatabaseTarget = DatabaseTarget {
    source: DatabaseId::DEFAULT,
    dest: DatabaseId::DEFAULT,
    restore_id: 0,
    restore_cut: i64::MAX,
    event_source: crate::event::EventSource::Restore,
};

#[test]
fn every_section_names_its_collection() {
    let snap = TenantDataSnapshot {
        documents_versioned: vec![
            ("0:7:users:0000002a\x0000000000000000000001".into(), vec![]),
            ("0:7:ledger:0000002a\x0000000000000000000001".into(), vec![]),
        ],
        vectors: vec![("0:7:embeddings".into(), vec![])],
        kv_tables: vec![("0:7:sessions".into(), vec![])],
        edges: vec![(
            "follows\x00a\x00L\x00b\x0000000000000000000001".into(),
            vec![],
        )],
        ..Default::default()
    };
    let names: Vec<String> = restored_collection_names(7, DEFAULT_TARGET, &snap)
        .into_iter()
        .collect();
    assert_eq!(
        names,
        vec!["embeddings", "follows", "ledger", "sessions", "users"]
    );
}

/// A named database's sections name qualified collections. The warning
/// reads the bare names the destination catalog keys its tombstones by.
#[test]
fn a_named_database_yields_bare_names() {
    let target = DatabaseTarget {
        source: DatabaseId::new(1025),
        dest: DatabaseId::new(1030),
        restore_id: 0,
        restore_cut: i64::MAX,
        event_source: crate::event::EventSource::Restore,
    };
    let snap = TenantDataSnapshot {
        documents_versioned: vec![(
            "1025:7:1025/users:0000002a\x0000000000000000000001".into(),
            vec![],
        )],
        kv_tables: vec![("1025:7:1025/sessions".into(), vec![])],
        ..Default::default()
    };
    let names: Vec<String> = restored_collection_names(7, target, &snap)
        .into_iter()
        .collect();
    assert_eq!(names, vec!["sessions", "users"]);
}

#[test]
fn another_tenants_key_names_nothing() {
    let snap = TenantDataSnapshot {
        documents_versioned: vec![("0:8:users:0000002a\x0000000000000000000001".into(), vec![])],
        ..Default::default()
    };
    assert!(restored_collection_names(7, DEFAULT_TARGET, &snap).is_empty());
}

#[test]
fn rebind_scope_refuses_foreign_tenant_bind() {
    let foreign = SurrogateBindEntry {
        database_id: 0,
        tenant_id: 8,
        collection: "users".into(),
        pk: b"k1".to_vec(),
        surrogate: 1,
    };
    let err = validate_bind_scope(7, DEFAULT_TARGET, &[foreign])
        .expect_err("foreign tenant surrogate bind must fail");
    assert!(err.to_string().contains("not tenant 7"), "{err}");
}
