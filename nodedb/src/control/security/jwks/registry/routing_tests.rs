use super::*;

fn static_provider(name: &str, issuer: &str, audience: &str, tenant_id: u64) -> JwtProviderConfig {
    JwtProviderConfig {
        name: name.into(),
        jwks_url: format!("https://{name}.example/jwks.json"),
        issuer: issuer.into(),
        audience: audience.into(),
        tenant_id,
        revocation_url: None,
        revocation_poll_secs: 30,
        revocation_fail_closed: false,
    }
}

fn catalog_provider(
    name: &str,
    issuer: &str,
    audience: Option<&str>,
    tenant_id: u64,
) -> StoredOidcProvider {
    StoredOidcProvider {
        provider_name: name.into(),
        issuer: issuer.into(),
        jwks_uri: format!("https://{name}.example/jwks.json"),
        audience: audience.map(str::to_owned),
        tenant_id,
        claim_mapping: Vec::new(),
        revocation_url: None,
        revocation_poll_secs: 0,
        revocation_fail_closed: false,
        created_at_lsn: 0,
    }
}

#[test]
fn empty_or_unknown_issuer_rejected() {
    let statics = [static_provider("s1", "https://iss.example", "aud-a", 1)];
    let catalog = [catalog_provider(
        "c1",
        "https://iss.example",
        Some("aud-b"),
        2,
    )];

    assert_eq!(
        select_unified_provider(&statics, &catalog, "", &["aud-a".into()]).unwrap_err(),
        JwtError::InvalidIssuer
    );
    assert_eq!(
        select_unified_provider(
            &statics,
            &catalog,
            "https://other.example",
            &["aud-a".into()]
        )
        .unwrap_err(),
        JwtError::InvalidIssuer
    );
}

#[test]
fn distinct_audiences_route_across_static_and_catalog() {
    let statics = [static_provider("s1", "https://shared.example", "aud-s", 1)];
    let catalog = [catalog_provider(
        "c1",
        "https://shared.example",
        Some("aud-c"),
        2,
    )];

    let s = select_unified_provider(
        &statics,
        &catalog,
        "https://shared.example",
        &["aud-s".into()],
    )
    .expect("static route");
    assert!(matches!(s, UnifiedProvider::Static(_)));
    assert_eq!(s.name(), "s1");
    assert_eq!(s.tenant_id(), 1);

    let c = select_unified_provider(
        &statics,
        &catalog,
        "https://shared.example",
        &["aud-c".into()],
    )
    .expect("catalog route");
    assert!(matches!(c, UnifiedProvider::Catalog(_)));
    assert_eq!(c.name(), "c1");
    assert_eq!(c.tenant_id(), 2);

    assert_eq!(
        select_unified_provider(
            &statics,
            &catalog,
            "https://shared.example",
            &["aud-x".into()]
        )
        .unwrap_err(),
        JwtError::InvalidAudience
    );
}

#[test]
fn duplicate_exact_route_across_static_and_catalog_fails_closed() {
    let statics = [static_provider("s1", "https://dup.example", "api", 1)];
    let catalog = [catalog_provider(
        "c1",
        "https://dup.example",
        Some("api"),
        2,
    )];

    assert_eq!(
        select_unified_provider(&statics, &catalog, "https://dup.example", &["api".into()])
            .unwrap_err(),
        JwtError::InvalidIssuer
    );
    assert_eq!(
        select_unified_provider(&statics, &catalog, "https://dup.example", &["other".into()])
            .unwrap_err(),
        JwtError::InvalidIssuer
    );
}

#[test]
fn wildcard_sharing_issuer_across_static_and_catalog_fails_closed() {
    let statics = [static_provider("s_wild", "https://wild.example", "", 1)];
    let catalog = [catalog_provider(
        "c_exact",
        "https://wild.example",
        Some("api"),
        2,
    )];

    assert_eq!(
        select_unified_provider(&statics, &catalog, "https://wild.example", &["api".into()])
            .unwrap_err(),
        JwtError::InvalidIssuer
    );

    // Sole wildcard succeeds when no other candidate shares the issuer.
    let sole = select_unified_provider(&statics, &[], "https://wild.example", &["anything".into()])
        .expect("sole wildcard");
    assert_eq!(sole.name(), "s_wild");

    let cat = [catalog_provider("c_wild", "https://wild2.example", None, 3)];
    let sole_cat = select_unified_provider(&[], &cat, "https://wild2.example", &[])
        .expect("sole catalog wildcard");
    assert_eq!(sole_cat.name(), "c_wild");
}

#[test]
fn multi_audience_matching_two_providers_fails_closed() {
    let statics = [static_provider("s1", "https://multi.example", "aud-1", 1)];
    let catalog = [catalog_provider(
        "c1",
        "https://multi.example",
        Some("aud-2"),
        2,
    )];

    assert_eq!(
        select_unified_provider(
            &statics,
            &catalog,
            "https://multi.example",
            &["aud-1".into(), "aud-2".into()],
        )
        .unwrap_err(),
        JwtError::InvalidIssuer
    );
}
