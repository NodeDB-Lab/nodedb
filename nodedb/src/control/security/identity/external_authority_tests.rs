use proptest::prelude::*;

use super::*;

#[test]
fn external_conversion_strips_authority_and_uses_provider_tenant() {
    let roles = vec!["superuser".into(), "readwrite".into(), "custom".into()];
    let identity = identity_from_external_claims(
        ExternalClaims {
            user_id: 7,
            subject: "external",
            provider: "https://idp.example.com",
            role_names: &roles,
            asserted_superuser: true,
        },
        ExternalProviderBinding::default_database(TenantId::new(42)),
    );

    assert_eq!(identity.tenant_id, TenantId::new(42));
    assert_eq!(
        identity.auth_provider.as_deref(),
        Some("https://idp.example.com")
    );
    assert!(!identity.is_superuser());
    assert!(!identity.roles.contains(&Role::Superuser));
    assert!(identity.roles.contains(&Role::ReadWrite));
    assert!(identity.roles.contains(&Role::Custom("custom".into())));
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn external_claims_never_control_superuser_or_tenant(
        role_names in prop::collection::vec(
            prop::string::string_regex("[A-Za-z0-9_-]{0,24}")
                .expect("bounded role-name regex must be valid"),
            0..16,
        ),
        asserted_superuser in any::<bool>(),
        claim_tenant in 0_u64..=1_000_000,
        provider_tenant in 0_u64..=1_000_000,
    ) {
        // `claim_tenant` represents the legacy tenant assertion decoded
        // before this conversion boundary. It is deliberately absent from
        // `ExternalClaims`; include it in an otherwise untrusted claim
        // field to exercise arbitrary claim values without giving it
        // tenant authority.
        let subject = format!("external-{claim_tenant}");
        let identity = identity_from_external_claims(
            ExternalClaims {
                user_id: 7,
                subject: &subject,
                provider: "https://idp.example.com",
                role_names: &role_names,
                asserted_superuser,
            },
            ExternalProviderBinding::default_database(TenantId::new(provider_tenant)),
        );

        prop_assert!(!identity.is_superuser());
        prop_assert!(!identity.roles.contains(&Role::Superuser));
        prop_assert_eq!(
            identity.tenant_id,
            TenantId::new(provider_tenant),
            "claim tenant {} must not control the identity tenant",
            claim_tenant
        );
    }
}
