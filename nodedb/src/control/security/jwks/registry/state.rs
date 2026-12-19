// SPDX-License-Identifier: BUSL-1.1

//! The `JwksRegistry` struct and the intermediate `DecodedToken` shared by
//! every other file in this package.

use std::collections::HashMap;
use std::sync::Arc;

use crate::config::auth::{JwtAuthConfig, JwtProviderConfig};
use crate::control::security::egress::EgressPolicy;
use crate::control::security::jwks::cache::JwksCache;
use crate::control::security::jwt::JwtClaims;
use crate::control::security::revocation::{RevocationIndexHandle, RevocationPoller};
use crate::control::security::sessions::SessionRegistry;

use super::header::JwtHeader;
use super::targets::RefreshTargets;
use super::verified::ProviderKey;

/// Multi-provider JWKS registry.
///
/// Manages providers, caches keys, and validates JWT tokens.
/// Lives on the Control Plane (Send + Sync).
pub struct JwksRegistry {
    pub(super) providers: Vec<JwtProviderConfig>,
    pub(super) cache: Arc<JwksCache>,
    pub(super) config: JwtAuthConfig,
    pub(super) policy: Arc<EgressPolicy>,
    /// The endpoints the refresh task fetches: static providers and every
    /// catalog provider registered on this node.
    pub(super) targets: Arc<parking_lot::RwLock<RefreshTargets>>,
    /// Per-provider (static and catalog) revocation feed index handles.
    pub(super) revocations: parking_lot::RwLock<HashMap<ProviderKey, RevocationIndexHandle>>,
    /// Revocation pollers primed during `init` and moved into background tasks.
    pub(super) revocation_pollers: parking_lot::Mutex<Vec<RevocationPoller>>,
    /// Per-catalog-provider stop signals for live revocation poll loops.
    pub(super) catalog_revocation_stops:
        parking_lot::Mutex<HashMap<String, tokio::sync::watch::Sender<bool>>>,
    /// Shared session registry passed to runtime-spawned catalog revocation pollers.
    pub(super) session_registry: parking_lot::RwLock<Option<Arc<SessionRegistry>>>,
}

/// JWT broken into its three base64url-encoded parts plus the decoded
/// header and payload. Produced by [`JwksRegistry::decode_unverified`].
///
/// The `parts` slices borrow from the original token string and are reused
/// when reconstructing the signing input for signature verification — no
/// re-split, no re-decode.
pub(super) struct DecodedToken<'a> {
    pub(super) parts: [&'a str; 3],
    pub(super) header: JwtHeader,
    pub(super) claims: JwtClaims,
}

#[cfg(test)]
impl JwksRegistry {
    pub(crate) fn insert_static_test_key(
        &self,
        provider_name: &str,
        key: crate::control::security::jwks::key::VerificationKey,
    ) {
        self.cache.update_provider(
            &super::cache_identity::static_cache_identity(provider_name),
            vec![key],
        );
    }
}
