use std::sync::Arc;

use super::*;
use crate::config::auth::JwtAuthConfig;
use crate::control::security::egress::EgressPolicy;

fn stored(name: &str, jwks_uri: &str) -> StoredOidcProvider {
    StoredOidcProvider {
        provider_name: name.to_string(),
        issuer: format!("https://{name}.example"),
        jwks_uri: jwks_uri.to_string(),
        audience: None,
        tenant_id: 1,
        claim_mapping: Vec::new(),
        revocation_url: None,
        revocation_poll_secs: 0,
        revocation_fail_closed: false,
        created_at_lsn: 1,
    }
}

/// A metadata image replaces the catalog with no entry to apply, so a sync
/// must add new providers and drop the ones the image no longer holds.
#[tokio::test]
async fn a_sync_holds_exactly_the_listed_providers() {
    let registry = Arc::new(
        JwksRegistry::init(JwtAuthConfig::default(), Arc::new(EgressPolicy::strict()))
            .await
            .expect("a registry with no static provider"),
    );
    let dropped = registry.register_catalog_provider("dropped", "https://d.example/jwks");
    registry
        .cache
        .update_provider(&dropped.cache_identity, Vec::new());

    registry.sync_catalog_providers(&[stored("kept", "https://k.example/jwks")]);

    assert!(registry.has_catalog_provider("kept"));
    assert!(!registry.has_catalog_provider("dropped"));
    assert!(!registry.cache.has_provider(&dropped.cache_identity));
}

#[tokio::test]
async fn a_moved_or_dropped_provider_loses_its_cached_keys() {
    let registry = JwksRegistry::init(JwtAuthConfig::default(), Arc::new(EgressPolicy::strict()))
        .await
        .expect("a registry with no static provider");
    let first = registry.register_catalog_provider("idp", "https://a.example/jwks");
    registry
        .cache
        .update_provider(&first.cache_identity, Vec::new());
    assert!(registry.has_catalog_provider("idp"));

    // ALTER-style re-registration under a new endpoint.
    let moved = registry.register_catalog_provider("idp", "https://b.example/jwks");
    assert_ne!(moved.cache_identity, first.cache_identity);
    assert!(!registry.cache.has_provider(&first.cache_identity));
    registry
        .cache
        .update_provider(&moved.cache_identity, Vec::new());

    // The same endpoint keeps its keys.
    let same = registry.register_catalog_provider("idp", "https://b.example/jwks");
    assert!(registry.cache.has_provider(&same.cache_identity));

    registry.unregister_catalog_provider("idp");
    assert!(!registry.has_catalog_provider("idp"));
    assert!(!registry.cache.has_provider(&moved.cache_identity));
}
