use serde_json::json;

use super::super::types::RedactionMode;
use super::*;

fn make_policy(
    name: &str,
    tenant_id: u64,
    collection: &str,
    for_role: &str,
    rules: Vec<RedactionRule>,
) -> RedactionPolicy {
    RedactionPolicy {
        name: name.into(),
        tenant_id,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: for_role.into(),
        rules,
    }
}

#[test]
fn mask_redaction() {
    let store = RedactionStore::new();
    store.create_policy(make_policy(
        "mask_pii",
        1,
        "users",
        "support",
        vec![
            RedactionRule {
                field: "email".into(),
                mode: RedactionMode::Mask("***@***.com".into()),
            },
            RedactionRule {
                field: "ssn".into(),
                mode: RedactionMode::Mask("***-**-****".into()),
            },
        ],
    ));

    let mut doc = json!({"email": "alice@example.com", "ssn": "123-45-6789", "name": "Alice"});
    store.apply(1, "users", &["support".into()], &mut doc);

    assert_eq!(doc["email"], "***@***.com");
    assert_eq!(doc["ssn"], "***-**-****");
    assert_eq!(doc["name"], "Alice"); // Not redacted.
}

#[test]
fn hash_pseudonymization() {
    let store = RedactionStore::new();
    store.create_policy(make_policy(
        "pseudo",
        1,
        "users",
        "analyst",
        vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Hash,
        }],
    ));

    let mut doc1 = json!({"email": "alice@example.com"});
    let mut doc2 = json!({"email": "alice@example.com"});
    store.apply(1, "users", &["analyst".into()], &mut doc1);
    store.apply(1, "users", &["analyst".into()], &mut doc2);

    // Same input → same hash (joinable).
    assert_eq!(doc1["email"], doc2["email"]);
    // But not the original value.
    assert_ne!(doc1["email"], "alice@example.com");
    assert!(doc1["email"].as_str().unwrap().starts_with("hash:"));
}

#[test]
fn hash_ignores_json_quoting() {
    // Regression: hashing `value.to_string()` on a JSON string hashes
    // the value *with* surrounding quotes, producing a digest that
    // doesn't match `sha256("alice@example.com")`. The raw scalar
    // must be hashed instead.
    use sha2::{Digest, Sha256};

    let store = RedactionStore::new();
    store.create_policy(make_policy(
        "pseudo",
        1,
        "users",
        "analyst",
        vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Hash,
        }],
    ));

    let mut doc = json!({"email": "alice@example.com"});
    store.apply(1, "users", &["analyst".into()], &mut doc);

    let expected = format!("hash:{:x}", Sha256::digest("alice@example.com".as_bytes()));
    assert_eq!(doc["email"], expected);
}

#[test]
fn no_policy_no_redaction() {
    let store = RedactionStore::new();
    let mut doc = json!({"email": "alice@example.com"});
    store.apply(1, "users", &["admin".into()], &mut doc);
    assert_eq!(doc["email"], "alice@example.com");
}

#[test]
fn tenant_scoping_isolates_same_collection_and_role() {
    // Two tenants with the same collection name and role must get
    // independent policies — collection names are not unique across
    // tenants, so keying the store without tenant_id would let one
    // tenant's redaction policy leak onto another tenant's rows.
    let store = RedactionStore::new();
    store.create_policy(make_policy(
        "tenant_a_mask",
        1,
        "users",
        "support",
        vec![RedactionRule {
            field: "email".into(),
            mode: RedactionMode::Mask("***@tenant-a.com".into()),
        }],
    ));

    // Tenant 2 has no policy for users/support — must not see tenant 1's rule.
    let mut doc_tenant_2 = json!({"email": "bob@example.com"});
    store.apply(2, "users", &["support".into()], &mut doc_tenant_2);
    assert_eq!(doc_tenant_2["email"], "bob@example.com");

    let mut doc_tenant_1 = json!({"email": "alice@example.com"});
    store.apply(1, "users", &["support".into()], &mut doc_tenant_1);
    assert_eq!(doc_tenant_1["email"], "***@tenant-a.com");

    assert_eq!(store.policy_count(), 1);
}

#[test]
fn policy_count_and_list_all_flat() {
    let store = RedactionStore::new();
    store.create_policy(make_policy("p1", 1, "users", "support", vec![]));
    store.create_policy(make_policy("p2", 2, "users", "support", vec![]));
    assert_eq!(store.policy_count(), 2);
    assert_eq!(store.list_all_flat().len(), 2);
}
