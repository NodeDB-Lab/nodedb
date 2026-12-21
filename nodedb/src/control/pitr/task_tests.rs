use super::*;
use crate::storage::snapshot::{SNAPSHOT_FORMAT_VERSION, SnapshotKind, SnapshotMeta};
use crate::types::Lsn;

fn catalog_created_at(secs: &[u64]) -> SnapshotCatalog {
    let mut catalog = SnapshotCatalog::new();
    for (id, &at) in secs.iter().enumerate() {
        catalog.add(SnapshotMeta {
            format_version: SNAPSHOT_FORMAT_VERSION,
            snapshot_id: id as u64,
            begin_lsn: Lsn::new(1),
            end_lsn: Lsn::new(1),
            applied_high_lsn: Lsn::new(1),
            created_at_us: at * 1_000_000,
            created_by: "node-1".into(),
            kind: SnapshotKind::Base,
            parent_id: None,
            data_bytes: 0,
        });
    }
    catalog
}

#[test]
fn with_no_base_the_first_run_is_immediate() {
    let delay = first_delay(&SnapshotCatalog::new(), 1_000, Duration::from_secs(60));
    assert_eq!(delay, Duration::ZERO);
}

#[test]
fn a_restart_keeps_the_schedule_of_the_newest_base() {
    let catalog = catalog_created_at(&[100, 940]);
    let delay = first_delay(&catalog, 1_000, Duration::from_secs(100));
    assert_eq!(delay, Duration::from_secs(40));
    let overdue = first_delay(&catalog, 5_000, Duration::from_secs(100));
    assert_eq!(overdue, Duration::ZERO);
}
