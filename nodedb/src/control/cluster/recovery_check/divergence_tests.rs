use super::*;

#[test]
fn labels_are_stable() {
    let d = Divergence::new(DivergenceKind::MissingInRegistry {
        registry: "permissions",
        key: "alice".into(),
    });
    assert_eq!(d.kind.label(), "missing_in_registry");
    assert!(!d.kind.is_integrity());
}

#[test]
fn table_load_error_is_integrity() {
    let d = Divergence::new(DivergenceKind::TableLoadError {
        table: "continuous_aggregates",
        detail: "table does not exist".into(),
    });
    assert_eq!(d.kind.label(), "table_load_error");
    assert!(d.kind.is_integrity());
    assert!(d.to_string().contains("continuous_aggregates"));
}

#[test]
fn integrity_flag() {
    let d = Divergence::new(DivergenceKind::DanglingReference {
        from_kind: "owner",
        from_key: "collection:1:foo".into(),
        to_kind: "user",
        to_key: "bob".into(),
    });
    assert!(d.kind.is_integrity());
    assert!(d.to_string().contains("dangling reference"));
}
