use crate::storage::snapshot::{SNAPSHOT_FORMAT_VERSION, SnapshotKind, SnapshotMeta};
use crate::types::Lsn;

use super::*;

fn base(id: u64, applied_high: u64, metadata_captured_index: u64) -> Base {
    Base {
        prefix: format!("snap-{id}"),
        meta: SnapshotMeta {
            format_version: SNAPSHOT_FORMAT_VERSION,
            snapshot_id: id,
            begin_lsn: Lsn::new(applied_high),
            end_lsn: Lsn::new(applied_high),
            applied_high_lsn: Lsn::new(applied_high),
            created_at_us: id,
            created_by: "node-1".into(),
            kind: SnapshotKind::Base,
            parent_id: None,
            data_bytes: 0,
        },
        metadata_applied_index: metadata_captured_index.min(1),
        metadata_captured_index,
        metadata_timeline: 0,
    }
}

#[test]
fn the_base_holds_nothing_the_restore_drops() {
    let bases = [
        base(1, 10, 5),
        base(2, 20, 9),
        base(3, 30, 12),
        base(4, 40, 0),
    ];
    let pick = |point, first_dropped, first_entry| {
        pick_base(&bases, point, first_dropped, first_entry).map(|b| b.meta.snapshot_id)
    };
    assert_eq!(pick(20, Some(35), None).unwrap(), 3);
    assert_eq!(
        pick(20, Some(25), None).unwrap(),
        2,
        "base 3 holds a dropped write"
    );
    assert_eq!(
        pick(10, None, None).unwrap(),
        2,
        "base 3 captured catalogs after the point"
    );
    assert_eq!(
        pick(20, None, Some(12)).unwrap(),
        2,
        "base 3's catalogs hold the dropped metadata entry 12"
    );
    assert!(
        matches!(
            pick(20, Some(5), None),
            Err(RestoreError::NoClusterBase {
                restore_point: 20,
                first_dropped_lsn: Some(5)
            })
        ),
        "every base holds a dropped write"
    );
}
