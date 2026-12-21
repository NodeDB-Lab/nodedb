use super::*;

fn jwt_section(body: &str) -> JwtAuthConfig {
    toml::from_str(body).expect("the [auth.jwt] section must deserialize")
}

/// The enforcement knobs must survive the config file → struct hop that
/// the server-config loader performs; a knob that never arrives cannot be
/// enforced no matter what the enforcement site does.
#[test]
fn jwt_policy_knobs_load_from_a_config_section() {
    let config = jwt_section(
        r#"
        jit_provisioning = true
        jit_sync_claims = false
        enforce_scopes = true
        status_claim = "account_status"
        blocked_statuses = ["suspended"]

        [claims]
        upn = "email"
        "#,
    );
    config
        .validate(&crate::control::security::egress::EgressPolicy::strict())
        .expect("section must be valid");

    assert!(config.jit_provisioning);
    assert!(!config.jit_sync_claims);
    assert!(config.enforce_scopes);
    assert_eq!(config.status_claim.as_deref(), Some("account_status"));
    assert_eq!(config.blocked_statuses, vec!["suspended".to_owned()]);
    assert_eq!(config.claims.get("upn").map(String::as_str), Some("email"));
}

#[test]
fn claim_remap_onto_an_unread_field_fails_validation() {
    let config = jwt_section(
        r#"
        [claims]
        upn = "e_mail"
        "#,
    );
    let err = config
        .validate(&crate::control::security::egress::EgressPolicy::strict())
        .expect_err("a mapping no reader consults must fail startup");
    assert!(err.to_string().contains("unknown field"));
}

#[test]
fn provider_revocation_defaults_and_validation() {
    let strict = crate::control::security::egress::EgressPolicy::strict();
    let cfg = jwt_section(
        r#"
        [[providers]]
        name = "idp"
        jwks_url = "https://auth.example.com/.well-known/jwks.json"
        issuer = "https://auth.example.com"
        audience = "nodedb"
        tenant_id = 1
        revocation_url = "https://auth.example.com/v1/revocations"
        "#,
    );
    cfg.validate(&strict).expect("valid https revocation_url");
    assert_eq!(cfg.providers[0].revocation_poll_secs, 30);
    assert!(!cfg.providers[0].revocation_fail_closed);

    let unsafe_url = jwt_section(
        r#"
        [[providers]]
        name = "idp"
        jwks_url = "https://auth.example.com/.well-known/jwks.json"
        issuer = "https://auth.example.com"
        tenant_id = 1
        revocation_url = "http://auth.example.com/v1/revocations"
        "#,
    );
    assert!(unsafe_url.validate(&strict).is_err());

    let zero_poll = jwt_section(
        r#"
        [[providers]]
        name = "idp"
        jwks_url = "https://auth.example.com/.well-known/jwks.json"
        issuer = "https://auth.example.com"
        tenant_id = 1
        revocation_url = "https://auth.example.com/v1/revocations"
        revocation_poll_secs = 0
        "#,
    );
    assert!(zero_poll.validate(&strict).is_err());
}

#[test]
fn revocation_stale_threshold_defaults_to_60_and_validates_against_poll() {
    let strict = crate::control::security::egress::EgressPolicy::strict();
    let default_cfg = JwtAuthConfig::default();
    assert_eq!(default_cfg.revocation_stale_threshold_secs, 60);
    default_cfg.validate(&strict).expect("default config valid");

    let parsed = jwt_section(
        r#"
        revocation_stale_threshold_secs = 15
        max_token_lifetime_secs = 60
        [[providers]]
        name = "fast-poll"
        jwks_url = "https://idp.example.com/jwks.json"
        issuer = "https://idp.example.com"
        tenant_id = 1
        revocation_url = "https://idp.example.com/revocations"
        revocation_poll_secs = 2
        revocation_fail_closed = true
        "#,
    );
    let allow_idp = crate::control::security::egress::EgressPolicy::from_parts(
        true,
        &["idp.example.com".into()],
        &[],
    )
    .expect("policy");
    parsed
        .validate(&allow_idp)
        .expect("decoupled threshold > poll_secs valid");
    assert_eq!(parsed.revocation_stale_threshold_secs, 15);
    assert_eq!(parsed.max_token_lifetime_secs, 60);

    let zero = jwt_section("revocation_stale_threshold_secs = 0");
    assert!(zero.validate(&strict).is_err());

    let self_dos = jwt_section(
        r#"
        revocation_stale_threshold_secs = 15
        [[providers]]
        name = "slow-poll"
        jwks_url = "https://idp.example.com/jwks.json"
        issuer = "https://idp.example.com"
        tenant_id = 1
        revocation_url = "https://idp.example.com/revocations"
        revocation_poll_secs = 30
        revocation_fail_closed = true
        "#,
    );
    assert!(
        self_dos.validate(&allow_idp).is_err(),
        "fail_closed with stale_threshold <= poll_secs must be rejected"
    );
}
