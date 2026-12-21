use super::*;
use crate::control::security::catalog::types::SystemCatalog;

fn make_catalog() -> (SystemCatalog, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let cat = SystemCatalog::open(&dir.path().join("system.redb")).unwrap();
    (cat, dir)
}

fn make_enum(name: &str, database_id: u64, tenant_id: u64, oid: u32) -> StoredCustomType {
    StoredCustomType {
        database_id,
        tenant_id,
        name: name.to_string(),
        def: CustomTypeDef::Enum {
            labels: vec!["active".into(), "inactive".into()],
        },
        oid,
        created_at: 1000,
    }
}

#[test]
fn put_and_load() {
    let (cat, _dir) = make_catalog();
    cat.put_custom_type(&make_enum("status", 2, 1, 70001))
        .unwrap();

    let all = cat.load_all_custom_types().unwrap();
    assert_eq!(all.len(), 1);
    assert_eq!(all[0].name, "status");
    assert_eq!(all[0].oid, 70001);
}

#[test]
fn get_single() {
    let (cat, _dir) = make_catalog();
    cat.put_custom_type(&make_enum("mood", 2, 1, 70001))
        .unwrap();

    assert!(cat.get_custom_type(2, 1, "mood").unwrap().is_some());
    assert!(cat.get_custom_type(2, 1, "nonexistent").unwrap().is_none());
}

#[test]
fn delete_custom_type() {
    let (cat, _dir) = make_catalog();
    cat.put_custom_type(&make_enum("color", 2, 1, 70001))
        .unwrap();
    assert!(cat.delete_custom_type(2, 1, "color").unwrap());
    assert!(!cat.delete_custom_type(2, 1, "color").unwrap());
}

#[test]
fn tenant_isolation() {
    let (cat, _dir) = make_catalog();
    cat.put_custom_type(&make_enum("x", 2, 1, 70001)).unwrap();
    cat.put_custom_type(&make_enum("x", 2, 2, 70002)).unwrap();

    let t1 = cat.load_custom_types_for_tenant(2, 1).unwrap();
    assert_eq!(t1.len(), 1);
    assert_eq!(t1[0].oid, 70001);

    let t2 = cat.load_custom_types_for_tenant(2, 2).unwrap();
    assert_eq!(t2.len(), 1);
    assert_eq!(t2[0].oid, 70002);
}

#[test]
fn load_in_database_excludes_another_database() {
    let (cat, _dir) = make_catalog();
    cat.put_custom_type(&make_enum("x", 2, 1, 70001)).unwrap();
    cat.put_custom_type(&make_enum("x", 2, 5, 70002)).unwrap();
    cat.put_custom_type(&make_enum("x", 3, 1, 70003)).unwrap();

    assert_eq!(cat.load_custom_types_in_database(2).unwrap().len(), 2);
    assert_eq!(cat.load_custom_types_in_database(3).unwrap().len(), 1);
}

#[test]
fn composite_roundtrip() {
    let (cat, _dir) = make_catalog();
    let def = StoredCustomType {
        database_id: 2,
        tenant_id: 1,
        name: "address".into(),
        def: CustomTypeDef::Composite {
            fields: vec![
                CompositeField {
                    name: "street".into(),
                    type_name: "TEXT".into(),
                },
                CompositeField {
                    name: "city".into(),
                    type_name: "TEXT".into(),
                },
            ],
        },
        oid: 70100,
        created_at: 0,
    };
    cat.put_custom_type(&def).unwrap();
    let got = cat.get_custom_type(2, 1, "address").unwrap().unwrap();
    match got.def {
        CustomTypeDef::Composite { fields } => {
            assert_eq!(fields.len(), 2);
            assert_eq!(fields[0].name, "street");
        }
        _ => panic!("expected composite"),
    }
}

/// One name, two databases, one tenant: each database keeps its own type
/// and its own OID, and a delete in one leaves the other whole. Drop the
/// `database_id` segment from the key and this fails.
#[test]
fn custom_types_of_one_database_survive_a_delete_in_another() {
    let (cat, _dir) = make_catalog();

    cat.put_custom_type(&make_enum("addr", 1, 7, 70011))
        .unwrap();
    cat.put_custom_type(&make_enum("addr", 2, 7, 70012))
        .unwrap();

    let first = cat.get_custom_type(1, 7, "addr").unwrap().unwrap();
    let second = cat.get_custom_type(2, 7, "addr").unwrap().unwrap();
    assert_eq!(first.oid, 70011);
    assert_eq!(second.oid, 70012);
    assert_ne!(
        first.oid, second.oid,
        "pgwire clients see the OID, so the two types must not share one"
    );

    assert!(cat.delete_custom_type(1, 7, "addr").unwrap());

    assert!(cat.get_custom_type(1, 7, "addr").unwrap().is_none());
    assert_eq!(
        cat.get_custom_type(2, 7, "addr").unwrap().unwrap().oid,
        70012,
        "the other database keeps its type"
    );
}
