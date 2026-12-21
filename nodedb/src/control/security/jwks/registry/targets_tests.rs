use super::*;

fn target(identity: &str, name: &str) -> RefreshTarget {
    RefreshTarget {
        cache_identity: identity.into(),
        provider_name: name.into(),
        jwks_url: format!("https://{name}.example/jwks.json"),
    }
}

#[test]
fn catalog_providers_register_replace_and_unregister() {
    let mut targets = RefreshTargets::with_statics(vec![target("static:a", "a")]);
    assert_eq!(targets.put_catalog(target("catalog:b1", "b")), None);
    let replaced = targets.put_catalog(target("catalog:b2", "b"));
    assert_eq!(
        replaced.map(|t| t.cache_identity),
        Some("catalog:b1".into())
    );
    let names: Vec<String> = targets
        .snapshot()
        .into_iter()
        .map(|t| t.cache_identity)
        .collect();
    assert_eq!(
        names,
        vec!["static:a".to_string(), "catalog:b2".to_string()]
    );
    assert!(targets.remove_catalog("b").is_some());
    assert_eq!(targets.snapshot().len(), 1);
}
