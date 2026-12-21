use super::*;

#[test]
fn descriptor_anomaly_is_permanent() {
    let error = crate::Error::DescriptorVersionAnomaly {
        descriptor: "orders".into(),
        carried: 1,
        prior: 1,
    };
    assert_eq!(classify(&error), ApplyFailureClass::Permanent);
}

#[test]
fn storage_failure_is_transient() {
    let error = crate::Error::Storage {
        engine: "catalog".into(),
        detail: "no space left on device".into(),
    };
    assert_eq!(classify(&error), ApplyFailureClass::Transient);
}

#[test]
fn unrecognized_failure_defaults_to_transient() {
    let error = crate::Error::Internal {
        detail: "metadata enrollment apply has no cluster transport".into(),
    };
    assert_eq!(classify(&error), ApplyFailureClass::Transient);
}

#[test]
fn wedge_keeps_the_first_recorded_cause() {
    let wedge = MetadataApplyWedge::default();
    assert!(!wedge.is_wedged());
    wedge.record(WedgeReport {
        raft_index: 3,
        last_applied_watermark: 2,
        entry_kind: "DdlPrepared".into(),
        error: "first".into(),
    });
    wedge.record(WedgeReport {
        raft_index: 3,
        last_applied_watermark: 2,
        entry_kind: "DdlPrepared".into(),
        error: "second".into(),
    });
    assert!(wedge.is_wedged());
    assert_eq!(
        wedge.report().map(|report| report.error),
        Some("first".to_string())
    );
}

#[test]
fn a_clear_removes_only_its_own_report() {
    let wedge = MetadataApplyWedge::default();
    let applier = WedgeReport {
        raft_index: 3,
        last_applied_watermark: 2,
        entry_kind: "DdlPrepared".into(),
        error: "applier".into(),
    };
    let floor = WedgeReport {
        raft_index: 9,
        last_applied_watermark: 8,
        entry_kind: "CutBarrier".into(),
        error: "floor".into(),
    };
    assert!(wedge.record(applier.clone()));
    assert!(!wedge.record(floor.clone()));
    assert!(!wedge.clear(&floor));
    assert_eq!(wedge.report(), Some(applier.clone()));
    assert!(wedge.clear(&applier));
    assert!(!wedge.is_wedged());
}
