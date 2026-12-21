use super::*;
use crate::control::security::redaction::RedactionMode;

fn make_catalog() -> SystemCatalog {
    let dir = tempfile::tempdir().unwrap();
    SystemCatalog::open(&dir.path().join("system.redb")).unwrap()
}

fn sample_policy(tenant_id: u64, collection: &str, for_role: &str) -> RedactionPolicy {
    RedactionPolicy {
        name: format!("policy_{for_role}"),
        tenant_id,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: for_role.into(),
        rules: vec![
            RedactionRule {
                field: "email".into(),
                mode: RedactionMode::Mask("***@***.com".into()),
            },
            RedactionRule {
                field: "ssn".into(),
                mode: RedactionMode::Hash,
            },
            RedactionRule {
                field: "notes".into(),
                mode: RedactionMode::Null,
            },
        ],
    }
}

/// A row without a display name is malformed and does not rehydrate.
#[test]
fn a_row_without_display_name_is_refused() {
    let mut stored =
        StoredRedactionPolicy::from_runtime(&sample_policy(1, "users", "support")).unwrap();
    stored.display_collection.clear();
    assert!(stored.to_runtime().is_err());
}

#[test]
fn put_get_delete_roundtrip() {
    let catalog = make_catalog();
    let runtime = sample_policy(1, "users", "support");
    let stored = StoredRedactionPolicy::from_runtime(&runtime).unwrap();
    catalog.put_redaction_policy(&stored).unwrap();

    let loaded = catalog
        .get_redaction_policy(1, "users", "support")
        .unwrap()
        .unwrap();
    let runtime2 = loaded.to_runtime().unwrap();
    assert_eq!(runtime2.name, "policy_support");
    assert_eq!(runtime2.collection, "users");
    assert_eq!(runtime2.for_role, "support");
    assert_eq!(runtime2.rules.len(), 3);

    assert!(matches!(
        &runtime2.rules[0].mode,
        RedactionMode::Mask(mask) if mask == "***@***.com"
    ));
    assert_eq!(runtime2.rules[0].field, "email");
    assert!(matches!(runtime2.rules[1].mode, RedactionMode::Hash));
    assert_eq!(runtime2.rules[1].field, "ssn");
    assert!(matches!(runtime2.rules[2].mode, RedactionMode::Null));
    assert_eq!(runtime2.rules[2].field, "notes");

    assert!(
        catalog
            .delete_redaction_policy(1, "users", "support")
            .unwrap()
    );
    assert!(
        catalog
            .get_redaction_policy(1, "users", "support")
            .unwrap()
            .is_none()
    );
}

#[test]
fn load_all_returns_every_tenant() {
    let catalog = make_catalog();
    for (tenant, role) in [(1, "support"), (1, "analyst"), (2, "support")] {
        let stored =
            StoredRedactionPolicy::from_runtime(&sample_policy(tenant, "x", role)).unwrap();
        catalog.put_redaction_policy(&stored).unwrap();
    }
    let all = catalog.load_all_redaction_policies().unwrap();
    assert_eq!(all.len(), 3);
}

#[test]
fn distinct_roles_coexist_and_delete_independently() {
    // Two policies differing only in `for_role` on the same
    // (tenant, collection) must be independently addressable — this
    // pins the 3-part key shape.
    let catalog = make_catalog();
    let support =
        StoredRedactionPolicy::from_runtime(&sample_policy(1, "users", "support")).unwrap();
    let analyst =
        StoredRedactionPolicy::from_runtime(&sample_policy(1, "users", "analyst")).unwrap();
    catalog.put_redaction_policy(&support).unwrap();
    catalog.put_redaction_policy(&analyst).unwrap();

    assert!(
        catalog
            .get_redaction_policy(1, "users", "support")
            .unwrap()
            .is_some()
    );
    assert!(
        catalog
            .get_redaction_policy(1, "users", "analyst")
            .unwrap()
            .is_some()
    );

    assert!(
        catalog
            .delete_redaction_policy(1, "users", "support")
            .unwrap()
    );
    assert!(
        catalog
            .get_redaction_policy(1, "users", "support")
            .unwrap()
            .is_none()
    );
    assert!(
        catalog
            .get_redaction_policy(1, "users", "analyst")
            .unwrap()
            .is_some()
    );
}
