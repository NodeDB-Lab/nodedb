use super::*;

fn enum_type(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    label: &str,
    oid: u32,
) -> StoredCustomType {
    StoredCustomType {
        database_id,
        tenant_id,
        name: name.into(),
        def: CustomTypeDef::Enum {
            labels: vec![label.into()],
        },
        oid,
        created_at: 0,
    }
}

/// `exists` answers per database, so a CREATE TYPE of the same name in a
/// second database is not refused as a duplicate. Drop the `database_id`
/// segment from the key and this fails.
#[test]
fn a_type_in_one_database_does_not_block_the_same_name_in_another() {
    let reg = CustomTypeRegistry::new();
    reg.register(enum_type(1, 7, "addr", "home", 70011));

    assert!(reg.exists(1, 7, "addr"));
    assert!(
        !reg.exists(2, 7, "addr"),
        "the second database has no such type, so CREATE must be accepted"
    );

    reg.register(enum_type(2, 7, "addr", "work", 70012));
    assert_eq!(reg.oid_for(1, 7, "addr"), Some(70011));
    assert_eq!(reg.oid_for(2, 7, "addr"), Some(70012));

    assert!(reg.unregister(1, 7, "addr"));
    assert!(!reg.exists(1, 7, "addr"));
    assert!(
        reg.exists(2, 7, "addr"),
        "the other database keeps its type"
    );
}

/// A label legal in one database is rejected in another that defines the
/// same type name differently.
#[test]
fn enum_labels_resolve_against_the_types_own_database() {
    let reg = CustomTypeRegistry::new();
    reg.register(enum_type(1, 7, "state", "draft", 70011));
    reg.register(enum_type(2, 7, "state", "live", 70012));

    assert!(reg.validate_enum_label(1, 7, "state", "draft").is_ok());
    assert!(reg.validate_enum_label(1, 7, "state", "live").is_err());
    assert!(reg.validate_enum_label(2, 7, "state", "live").is_ok());
}

/// The registry mirrors what the catalog wrote. A re-register under one
/// key replaces the entry and keeps the OID the catalog assigned.
#[test]
fn a_re_register_keeps_the_catalogs_oid() {
    let reg = CustomTypeRegistry::new();
    reg.register(enum_type(1, 7, "state", "draft", 70011));
    reg.register(enum_type(1, 7, "state", "live", 70011));

    assert_eq!(reg.oid_for(1, 7, "state"), Some(70011));
    assert_eq!(reg.list_for_tenant(1, 7).len(), 1);
    assert!(reg.validate_enum_label(1, 7, "state", "live").is_ok());
}
