use super::*;

#[test]
fn clean_report_is_acceptable() {
    let r = VerifyReport {
        applied_index_ok: true,
        applied_index_gap: 0,
        integrity_violations: vec![],
        integrity_repaired: 0,
        registry_divergences: HashMap::new(),
        all_repairs_ok: true,
        elapsed: Duration::from_millis(5),
    };
    assert!(r.is_acceptable());
    assert_eq!(r.total_registry_divergences(), 0);
}

#[test]
fn integrity_violation_not_acceptable() {
    let r = VerifyReport {
        applied_index_ok: true,
        applied_index_gap: 0,
        integrity_violations: vec![Divergence::new(
            super::super::divergence::DivergenceKind::OrphanRow {
                kind: "collection",
                key: "foo".into(),
                expected_parent_kind: "owner",
            },
        )],
        integrity_repaired: 0,
        registry_divergences: HashMap::new(),
        all_repairs_ok: true,
        elapsed: Duration::from_millis(5),
    };
    assert!(!r.is_acceptable());
}

#[test]
fn applied_index_gap_not_acceptable() {
    let r = VerifyReport {
        applied_index_ok: false,
        applied_index_gap: 42,
        integrity_violations: vec![],
        integrity_repaired: 0,
        registry_divergences: HashMap::new(),
        all_repairs_ok: true,
        elapsed: Duration::from_millis(5),
    };
    assert!(!r.is_acceptable());
}

#[test]
fn unrepairable_divergence_not_acceptable() {
    let mut d = HashMap::new();
    d.insert(
        "permissions",
        RegistryDivergenceCount {
            detected: 3,
            repaired: 2,
        },
    );
    let r = VerifyReport {
        applied_index_ok: true,
        applied_index_gap: 0,
        integrity_violations: vec![],
        integrity_repaired: 0,
        registry_divergences: d,
        all_repairs_ok: false,
        elapsed: Duration::from_millis(5),
    };
    assert!(!r.is_acceptable());
    assert_eq!(r.total_registry_divergences(), 3);
    assert_eq!(r.total_registry_repairs(), 2);
}

#[test]
fn display_formats_all_fields() {
    let r = VerifyReport {
        applied_index_ok: true,
        applied_index_gap: 0,
        integrity_violations: vec![],
        integrity_repaired: 0,
        registry_divergences: HashMap::new(),
        all_repairs_ok: true,
        elapsed: Duration::from_millis(12),
    };
    let s = r.to_string();
    assert!(s.contains("applied_index_ok=true"));
    assert!(s.contains("integrity_violations=0"));
}
