use super::super::key::{KeyType, VerificationKey};
use super::*;

fn test_key(kid: &str) -> VerificationKey {
    VerificationKey {
        kid: kid.into(),
        algorithm: "RS256".into(),
        key_type: KeyType::Rsa(vec![0x30, 0x82, 0x01]),
    }
}

#[test]
fn lookup_survives_panic_while_provider_cache_is_write_locked() {
    let cache = JwksCache::new(None);
    cache.update_provider("provider", vec![test_key("kid")]);
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _providers = cache.providers.write();
        panic!("simulated interrupted JWKS refresh");
    }));
    assert!(result.is_err());
    assert!(cache.get("provider", "kid").is_some());
}

#[test]
fn cache_get_and_update() {
    let cache = JwksCache::new(None);
    assert!(cache.get("provider1", "key1").is_none());

    cache.update_provider("provider1", vec![test_key("key1"), test_key("key2")]);

    assert!(cache.get("provider1", "key1").is_some());
    assert!(cache.get("provider1", "key2").is_some());
    assert!(cache.get("provider1", "key3").is_none());
    assert!(cache.get("other", "key1").is_none());
}

#[test]
fn refetch_rate_limiting() {
    let cache = JwksCache::new(None);
    cache.update_provider("p1", vec![test_key("k1")]);

    // Just updated — can't refetch within 60s.
    assert!(!cache.can_refetch("p1", 60));

    // Can refetch with 0s interval.
    assert!(cache.can_refetch("p1", 0));

    // Unknown provider — always allowed.
    assert!(cache.can_refetch("unknown", 60));
}

#[test]
fn staleness_check() {
    let cache = JwksCache::new(None);
    assert!(cache.is_stale("p1", 3600)); // No cache = stale.

    cache.update_provider("p1", vec![test_key("k1")]);
    assert!(!cache.is_stale("p1", 3600)); // Just updated = fresh.
    assert!(cache.is_stale("p1", 0)); // 0s max age = always stale.
}

#[test]
fn disk_roundtrip() {
    let key = test_key("disk-key-1");
    let disk = DiskKeyEntry::from_verification_key(&key);
    let restored = disk.to_verification_key().unwrap();
    assert_eq!(restored.kid, "disk-key-1");
    assert_eq!(restored.algorithm, "RS256");
}
