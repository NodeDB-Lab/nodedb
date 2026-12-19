// SPDX-License-Identifier: BUSL-1.1

//! Unified provider routing across static `[auth.jwt.providers]` and catalog
//! `CREATE OIDC PROVIDER` entries.

use crate::config::auth::JwtProviderConfig;
use crate::control::security::catalog::StoredOidcProvider;
use crate::control::security::jwt::JwtError;

use super::state::JwksRegistry;

/// A JWT provider selected by unified `(iss, aud)` routing.
#[derive(Debug, Clone, Copy)]
pub enum UnifiedProvider<'a> {
    Static(&'a JwtProviderConfig),
    Catalog(&'a StoredOidcProvider),
}

impl<'a> UnifiedProvider<'a> {
    pub fn name(self) -> &'a str {
        match self {
            Self::Static(p) => &p.name,
            Self::Catalog(p) => &p.provider_name,
        }
    }

    pub fn issuer(self) -> &'a str {
        match self {
            Self::Static(p) => &p.issuer,
            Self::Catalog(p) => &p.issuer,
        }
    }

    pub fn audience(self) -> Option<&'a str> {
        match self {
            Self::Static(p) => (!p.audience.is_empty()).then_some(p.audience.as_str()),
            Self::Catalog(p) => p.audience.as_deref().filter(|a| !a.is_empty()),
        }
    }

    pub fn tenant_id(self) -> u64 {
        match self {
            Self::Static(p) => p.tenant_id,
            Self::Catalog(p) => p.tenant_id,
        }
    }
}

/// Select one provider across static `[auth.jwt.providers]` and catalog
/// `CREATE OIDC PROVIDER` entries for `(iss, aud)`.
///
/// Fail-closed rules:
/// 1. Empty `iss` -> `InvalidIssuer`.
/// 2. No candidate matching `iss` -> `InvalidIssuer`.
/// 3. Any wildcard (`audience` empty/none) sharing `iss` with another candidate -> `InvalidIssuer`.
/// 4. Duplicate exact `(iss, aud)` across static & catalog (or matching multiple) -> `InvalidIssuer`.
/// 5. Sole exact audience match or sole wildcard -> `Ok(provider)`.
/// 6. Otherwise -> `InvalidAudience`.
pub fn select_unified_provider<'a>(
    statics: &'a [JwtProviderConfig],
    catalog: &'a [StoredOidcProvider],
    iss: &str,
    aud: &[String],
) -> Result<UnifiedProvider<'a>, JwtError> {
    if iss.is_empty() {
        return Err(JwtError::InvalidIssuer);
    }

    let candidates: Vec<UnifiedProvider<'a>> = statics
        .iter()
        .filter(|p| p.issuer == iss)
        .map(UnifiedProvider::Static)
        .chain(
            catalog
                .iter()
                .filter(|p| p.issuer == iss)
                .map(UnifiedProvider::Catalog),
        )
        .collect();

    if candidates.is_empty() {
        return Err(JwtError::InvalidIssuer);
    }

    let wildcard_count = candidates.iter().filter(|c| c.audience().is_none()).count();
    if wildcard_count > 0 && candidates.len() > 1 {
        return Err(JwtError::InvalidIssuer);
    }

    // Forbid duplicate exact `(iss, aud)` routes across static & catalog — fail closed.
    for (i, left) in candidates.iter().enumerate() {
        if let Some(left_aud) = left.audience() {
            for right in candidates.iter().skip(i + 1) {
                if right.audience() == Some(left_aud) {
                    return Err(JwtError::InvalidIssuer);
                }
            }
        }
    }

    // Exact equality against one element of the token's audience list.
    let mut exact_match: Option<UnifiedProvider<'a>> = None;
    for &candidate in &candidates {
        if candidate
            .audience()
            .is_some_and(|expected| aud.iter().any(|value| value == expected))
        {
            if exact_match.is_some() {
                return Err(JwtError::InvalidIssuer);
            }
            exact_match = Some(candidate);
        }
    }
    if let Some(matched) = exact_match {
        return Ok(matched);
    }

    if wildcard_count == 1 {
        return candidates.into_iter().next().ok_or(JwtError::InvalidIssuer);
    }

    Err(JwtError::InvalidAudience)
}

impl JwksRegistry {
    /// Configured static `[[auth.jwt.providers]]` entries.
    pub fn static_providers(&self) -> &[JwtProviderConfig] {
        &self.providers
    }

    /// Find the static provider matching a token's issuer and audience.
    pub(super) fn find_provider(
        &self,
        issuer: &str,
        audience: &[String],
    ) -> Result<&JwtProviderConfig, JwtError> {
        match select_unified_provider(&self.providers, &[], issuer, audience)? {
            UnifiedProvider::Static(provider) => Ok(provider),
            UnifiedProvider::Catalog(_) => Err(JwtError::InvalidIssuer),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn static_provider(
        name: &str,
        issuer: &str,
        audience: &str,
        tenant_id: u64,
    ) -> JwtProviderConfig {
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
        let sole =
            select_unified_provider(&statics, &[], "https://wild.example", &["anything".into()])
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
}
