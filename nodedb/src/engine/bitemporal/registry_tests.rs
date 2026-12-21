use super::*;

fn ret(audit_ms: u64, floor_ms: u64) -> BitemporalRetention {
    BitemporalRetention {
        data_retain_ms: 0,
        audit_retain_ms: audit_ms,
        minimum_audit_retain_ms: floor_ms,
    }
}

#[test]
fn register_accepts_above_floor() {
    let r = BitemporalRetentionRegistry::new();
    r.register(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "users",
        BitemporalEngineKind::DocumentStrict,
        ret(120_000, 60_000),
    )
    .unwrap();
    assert_eq!(r.len(), 1);
}

#[test]
fn register_rejects_below_floor() {
    let r = BitemporalRetentionRegistry::new();
    let err = r
        .register(
            DatabaseId::DEFAULT,
            TenantId::new(1),
            "users",
            BitemporalEngineKind::DocumentStrict,
            ret(60_000, 120_000),
        )
        .expect_err("must reject");
    matches!(err, RegisterError::Invalid(_));
    assert!(r.is_empty());
}

#[test]
fn register_replaces_existing() {
    let r = BitemporalRetentionRegistry::new();
    r.register(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "c",
        BitemporalEngineKind::EdgeStore,
        ret(60_000, 0),
    )
    .unwrap();
    r.register(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "c",
        BitemporalEngineKind::EdgeStore,
        ret(120_000, 0),
    )
    .unwrap();
    assert_eq!(r.len(), 1);
    assert_eq!(r.snapshot()[0].retention.audit_retain_ms, 120_000);
}

#[test]
fn unregister_is_idempotent() {
    let r = BitemporalRetentionRegistry::new();
    r.register(
        DatabaseId::DEFAULT,
        TenantId::new(1),
        "c",
        BitemporalEngineKind::Columnar,
        ret(60_000, 0),
    )
    .unwrap();
    r.unregister(DatabaseId::DEFAULT, TenantId::new(1), "c");
    r.unregister(DatabaseId::DEFAULT, TenantId::new(1), "c");
    assert!(r.is_empty());
}

#[test]
fn engine_wire_tag_matches() {
    assert_eq!(
        BitemporalEngineKind::EdgeStore.wire_tag(),
        TemporalPurgeEngine::EdgeStore
    );
    assert_eq!(
        BitemporalEngineKind::DocumentStrict.wire_tag(),
        TemporalPurgeEngine::DocumentStrict
    );
    assert_eq!(
        BitemporalEngineKind::Columnar.wire_tag(),
        TemporalPurgeEngine::Columnar
    );
    assert_eq!(
        BitemporalEngineKind::Crdt.wire_tag(),
        TemporalPurgeEngine::Crdt
    );
    assert_eq!(
        BitemporalEngineKind::Array.wire_tag(),
        TemporalPurgeEngine::Array
    );
}

#[test]
fn register_accepts_array_kind() {
    let r = BitemporalRetentionRegistry::new();
    r.register(
        DatabaseId::DEFAULT,
        TenantId::new(0),
        "my_array",
        BitemporalEngineKind::Array,
        ret(86_400_000, 0),
    )
    .unwrap();
    assert_eq!(r.len(), 1);
    let snap = r.snapshot();
    assert_eq!(snap[0].engine, BitemporalEngineKind::Array);
    assert_eq!(snap[0].collection, "my_array");
}
