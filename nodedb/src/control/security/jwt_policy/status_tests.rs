use super::*;

fn claims_with_status(value: Option<serde_json::Value>) -> JwtClaims {
    let mut extra = std::collections::HashMap::new();
    if let Some(value) = value {
        extra.insert("account_status".to_owned(), value);
    }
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
        extra,
    }
}

fn blocked() -> Vec<String> {
    vec!["suspended".to_owned(), "banned".to_owned()]
}

#[test]
fn blocked_status_value_is_rejected() {
    let claims = claims_with_status(Some(serde_json::json!("suspended")));
    assert_eq!(
        check_blocked_status(Some("account_status"), &blocked(), &claims),
        Err(JwtError::BlockedStatus)
    );
}

#[test]
fn allowed_status_value_is_accepted() {
    let claims = claims_with_status(Some(serde_json::json!("active")));
    assert_eq!(
        check_blocked_status(Some("account_status"), &blocked(), &claims),
        Ok(())
    );
}

/// A token that never carries the claim is not blocked — the knob denies
/// listed values, it does not make the claim mandatory.
#[test]
fn missing_status_claim_is_accepted() {
    let claims = claims_with_status(None);
    assert_eq!(
        check_blocked_status(Some("account_status"), &blocked(), &claims),
        Ok(())
    );
}

#[test]
fn casing_does_not_defeat_the_block() {
    let claims = claims_with_status(Some(serde_json::json!("SUSPENDED")));
    assert_eq!(
        check_blocked_status(Some("account_status"), &blocked(), &claims),
        Err(JwtError::BlockedStatus)
    );
}

#[test]
fn any_blocked_element_of_an_array_claim_rejects() {
    let claims = claims_with_status(Some(serde_json::json!(["active", "banned"])));
    assert_eq!(
        check_blocked_status(Some("account_status"), &blocked(), &claims),
        Err(JwtError::BlockedStatus)
    );
}

#[test]
fn uncomparable_object_claim_fails_closed() {
    let claims = claims_with_status(Some(serde_json::json!({ "state": "suspended" })));
    assert_eq!(
        check_blocked_status(Some("account_status"), &blocked(), &claims),
        Err(JwtError::BlockedStatus)
    );
}

#[test]
fn unconfigured_knob_is_inert() {
    let claims = claims_with_status(Some(serde_json::json!("suspended")));
    assert_eq!(check_blocked_status(None, &blocked(), &claims), Ok(()));
    assert_eq!(
        check_blocked_status(Some("account_status"), &[], &claims),
        Ok(())
    );
}
