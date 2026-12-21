use super::*;

fn claims_with(extra: Vec<(&str, serde_json::Value)>) -> JwtClaims {
    JwtClaims {
        sub: "alice".into(),
        tenant_id: 1,
        roles: Vec::new(),
        exp: 9_999_999_999,
        nbf: 0,
        iat: 1,
        iss: "https://idp.example.com".into(),
        aud: vec!["nodedb".into()],
        user_id: 7,
        jti: None,
        sid: None,
        token_use: None,
        is_superuser: false,
        extra: extra
            .into_iter()
            .map(|(key, value)| (key.to_owned(), value))
            .collect(),
    }
}

fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(source, target)| ((*source).to_owned(), (*target).to_owned()))
        .collect()
}

/// The whole point of the knob: a provider that calls the address
/// `upn` must land in the `email` field NodeDB reads.
#[test]
fn provider_named_claim_lands_in_the_field_nodedb_reads() {
    let mut claims = claims_with(vec![("upn", serde_json::json!("alice@example.com"))]);
    remap_claims(&map(&[("upn", "email")]), &mut claims);

    assert_eq!(
        claims.extra.get("email").and_then(|v| v.as_str()),
        Some("alice@example.com")
    );
    // The source claim survives so catalog claim-mapping rules written
    // against the provider's own names keep matching.
    assert!(claims.extra.contains_key("upn"));
}

#[test]
fn remap_onto_roles_replaces_the_typed_role_list() {
    let mut claims = claims_with(vec![("groups", serde_json::json!(["readwrite", "reader"]))]);
    remap_claims(&map(&[("groups", "roles")]), &mut claims);

    assert_eq!(
        claims.roles,
        vec!["readwrite".to_owned(), "reader".to_owned()]
    );
}

#[test]
fn absent_source_claim_changes_nothing() {
    let mut claims = claims_with(vec![("org", serde_json::json!("acme"))]);
    remap_claims(&map(&[("upn", "email")]), &mut claims);

    assert!(!claims.extra.contains_key("email"));
}

/// Keycloak nests roles under `realm_access`, so a dotted source path must
/// reach them; a flat lookup would silently map nothing.
#[test]
fn dotted_source_path_resolves_nested_claim() {
    let mut claims = claims_with(vec![(
        "realm_access",
        serde_json::json!({ "roles": ["admin"] }),
    )]);
    remap_claims(&map(&[("realm_access.roles", "roles")]), &mut claims);

    assert_eq!(claims.roles, vec!["admin".to_owned()]);
}

/// A claim name that legally contains a dot resolves by exact match and
/// shadows the traversal reading of the same string.
#[test]
fn literal_dotted_claim_name_wins_over_traversal() {
    let mut claims = claims_with(vec![
        ("realm_access.roles", serde_json::json!(["literal"])),
        (
            "realm_access",
            serde_json::json!({ "roles": ["traversed"] }),
        ),
    ]);
    remap_claims(&map(&[("realm_access.roles", "roles")]), &mut claims);

    assert_eq!(claims.roles, vec!["literal".to_owned()]);
}

#[test]
fn unknown_target_field_is_rejected_by_validation() {
    let err = validate_claim_remap(&map(&[("upn", "e_mail")]))
        .expect_err("a target no reader consults must fail startup");
    assert!(err.to_string().contains("unknown field"));
}

#[test]
fn two_sources_for_one_target_are_rejected_by_validation() {
    let err = validate_claim_remap(&map(&[("upn", "email"), ("mail", "email")]))
        .expect_err("an order-dependent winner must fail startup");
    assert!(err.to_string().contains("more than one claim"));
}

#[test]
fn valid_mapping_passes_validation() {
    assert!(validate_claim_remap(&map(&[("upn", "email"), ("grp", "groups")])).is_ok());
}
