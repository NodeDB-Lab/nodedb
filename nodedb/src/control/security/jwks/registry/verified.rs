// SPDX-License-Identifier: BUSL-1.1

//! Opaque proof that a token's claims passed JWKS signature, route, and time
//! validation, plus the `[auth.jwt]` claim policy applied on top of them.

use crate::control::security::jwt::JwtClaims;

/// Identifies which provider registry namespace verified a token.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) enum ProviderKey {
    Static(String),
    Catalog(String),
}

impl ProviderKey {
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Static(name) | Self::Catalog(name) => name.as_str(),
        }
    }
}

/// Opaque proof that claims passed JWKS signature, route, and time validation.
#[derive(Clone)]
pub struct VerifiedJwtClaims {
    pub(super) claims: JwtClaims,
    pub(super) provider: Option<ProviderKey>,
}

impl VerifiedJwtClaims {
    pub(super) fn for_static_provider(claims: JwtClaims, provider_name: String) -> Self {
        Self {
            claims,
            provider: Some(ProviderKey::Static(provider_name)),
        }
    }

    pub(super) fn for_catalog_provider(claims: JwtClaims, provider_name: String) -> Self {
        Self {
            claims,
            provider: Some(ProviderKey::Catalog(provider_name)),
        }
    }

    pub(crate) fn claims(&self) -> &JwtClaims {
        &self.claims
    }

    pub(crate) fn provider_key(&self) -> Option<&ProviderKey> {
        self.provider.as_ref()
    }

    pub(crate) fn provider_name(&self) -> Option<&str> {
        self.provider.as_ref().map(ProviderKey::name)
    }

    /// Test-only constructor: wraps already-"verified" claims without going
    /// through JWKS signature verification. Exists so callers elsewhere in
    /// the crate (e.g. `request_scope::builder` tests) can exercise the
    /// verified-JWT construction path without standing up a full JWKS
    /// registry.
    #[cfg(test)]
    pub(crate) fn new_for_test(claims: JwtClaims) -> Self {
        Self {
            claims,
            provider: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn new_for_test_with_provider(
        claims: JwtClaims,
        provider_name: impl Into<String>,
    ) -> Self {
        Self {
            claims,
            provider: Some(ProviderKey::Static(provider_name.into())),
        }
    }

    #[cfg(test)]
    pub(crate) fn new_for_test_with_catalog_provider(
        claims: JwtClaims,
        provider_name: impl Into<String>,
    ) -> Self {
        Self {
            claims,
            provider: Some(ProviderKey::Catalog(provider_name.into())),
        }
    }
}

/// Deliberately opaque: the wrapped claims carry the subject, audience, and
/// whatever custom fields the provider issues, so a derived `Debug` would put
/// them into any log line, panic message, or error report that formats a value
/// containing one. `Debug` exists only so `Result<VerifiedJwtClaims, _>` can be
/// unwrapped in tests; it intentionally reveals nothing.
impl std::fmt::Debug for VerifiedJwtClaims {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("VerifiedJwtClaims").finish_non_exhaustive()
    }
}
