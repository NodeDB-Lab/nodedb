use super::*;
use crate::storage::snapshot::{SNAPSHOT_FORMAT_VERSION, SnapshotKind, SnapshotMeta};
use crate::types::Lsn;

fn base(id: u64) -> SnapshotMeta {
    SnapshotMeta {
        format_version: SNAPSHOT_FORMAT_VERSION,
        snapshot_id: id,
        begin_lsn: Lsn::new(id),
        end_lsn: Lsn::new(id),
        applied_high_lsn: Lsn::new(id),
        created_at_us: id,
        created_by: "node-1".into(),
        kind: SnapshotKind::Base,
        parent_id: None,
        data_bytes: 0,
    }
}

#[test]
fn metrics_follow_the_catalog_and_every_outcome() {
    let state = PitrState::default();
    let metrics = SystemMetrics::new();
    let mut catalog = SnapshotCatalog::new();
    catalog.add(base(1));
    catalog.add(base(2));
    state.replace_catalog(catalog, Some(&metrics));
    assert_eq!(metrics.pitr_base_snapshots.load(Ordering::Relaxed), 2);
    assert_eq!(state.catalog().len(), 2);

    state.record_success(Some(&metrics), 100);
    assert_eq!(
        metrics
            .pitr_base_last_success_timestamp_seconds
            .load(Ordering::Relaxed),
        100
    );

    let error = crate::Error::Config {
        detail: "no key".into(),
    };
    state.record_failure(Some(&metrics), &error, 200);
    let failure = state.last_failure().unwrap();
    assert_eq!(failure.at_unix_secs, 200);
    assert!(failure.detail.contains("no key"), "{}", failure.detail);
    assert_eq!(metrics.pitr_base_failures_total.load(Ordering::Relaxed), 1);
    assert_eq!(
        metrics
            .pitr_base_last_failure_timestamp_seconds
            .load(Ordering::Relaxed),
        200
    );
}
