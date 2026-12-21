use super::*;

fn extra(pairs: Vec<(&str, serde_json::Value)>) -> HashMap<String, serde_json::Value> {
    pairs
        .into_iter()
        .map(|(key, value)| (key.to_owned(), value))
        .collect()
}

#[test]
fn top_level_key_resolves() {
    let claims = extra(vec![("email", serde_json::json!("alice@example.com"))]);
    assert_eq!(
        resolve_claim(&claims, "email").and_then(|v| v.as_str()),
        Some("alice@example.com")
    );
}

/// Keycloak's roles live one level down; a flat lookup never sees them.
#[test]
fn nested_path_is_traversed() {
    let claims = extra(vec![(
        "realm_access",
        serde_json::json!({ "roles": ["admin", "ops"] }),
    )]);
    assert_eq!(
        resolve_claim(&claims, "realm_access.roles"),
        Some(&serde_json::json!(["admin", "ops"]))
    );
}

#[test]
fn deeply_nested_path_is_traversed() {
    let claims = extra(vec![("a", serde_json::json!({ "b": { "c": "deep" } }))]);
    assert_eq!(
        resolve_claim(&claims, "a.b.c").and_then(|v| v.as_str()),
        Some("deep")
    );
}

/// A provider that legitimately names a claim with a dot in it must keep
/// working without an escaping syntax.
#[test]
fn literal_dotted_key_resolves_by_exact_match() {
    let claims = extra(vec![("custom:namespace.field", serde_json::json!("value"))]);
    assert_eq!(
        resolve_claim(&claims, "custom:namespace.field").and_then(|v| v.as_str()),
        Some("value")
    );
}

/// When both readings exist, the literal key wins — the operator wrote the
/// exact name the provider emits.
#[test]
fn literal_key_takes_precedence_over_traversal() {
    let claims = extra(vec![
        ("a.b", serde_json::json!("literal")),
        ("a", serde_json::json!({ "b": "traversed" })),
    ]);
    assert_eq!(
        resolve_claim(&claims, "a.b").and_then(|v| v.as_str()),
        Some("literal")
    );
}

#[test]
fn missing_and_non_object_paths_resolve_to_nothing() {
    let claims = extra(vec![("scalar", serde_json::json!("x"))]);
    assert!(resolve_claim(&claims, "absent").is_none());
    assert!(resolve_claim(&claims, "scalar.deeper").is_none());
    assert!(resolve_claim(&claims, "absent.deeper").is_none());
}

#[test]
fn string_list_accepts_both_provider_shapes() {
    assert_eq!(
        string_list(&serde_json::json!("admin")),
        Some(vec!["admin".to_owned()])
    );
    assert_eq!(
        string_list(&serde_json::json!(["admin", "ops"])),
        Some(vec!["admin".to_owned(), "ops".to_owned()])
    );
    assert_eq!(string_list(&serde_json::json!(42)), None);
}
