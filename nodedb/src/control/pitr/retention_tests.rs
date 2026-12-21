use super::*;
use crate::storage::snapshot::{SNAPSHOT_FORMAT_VERSION, SnapshotKind};

fn base(id: u64, begin: u64, applied_high: u64) -> ListedBase {
    ListedBase {
        prefix: format!("snap-{id}"),
        meta: SnapshotMeta {
            format_version: SNAPSHOT_FORMAT_VERSION,
            snapshot_id: id,
            begin_lsn: Lsn::new(begin),
            end_lsn: Lsn::new(begin),
            applied_high_lsn: Lsn::new(applied_high),
            created_at_us: id,
            created_by: "node-1".into(),
            kind: SnapshotKind::Base,
            parent_id: None,
            data_bytes: 0,
        },
        cold_segments: Vec::new(),
        chunk_ids: Vec::new(),
    }
}

fn ids(bases: &[ListedBase]) -> Vec<u64> {
    bases.iter().map(|base| base.meta.snapshot_id).collect()
}

fn n(keep: usize) -> NonZeroUsize {
    NonZeroUsize::new(keep).unwrap()
}

#[test]
fn retention_keeps_the_newest_n_and_deletes_the_rest() {
    let bases = vec![
        base(3, 30, 35),
        base(1, 10, 15),
        base(4, 40, 45),
        base(2, 20, 25),
    ];
    let plan = plan_retention(bases, "snap-4", n(2));
    assert_eq!(ids(&plan.keep), [3, 4]);
    assert_eq!(ids(&plan.delete), [1, 2], "deleted oldest first");
}

#[test]
fn the_only_base_is_never_deleted() {
    let plan = plan_retention(vec![base(1, 10, 15)], "snap-1", n(1));
    assert_eq!(ids(&plan.keep), [1]);
    assert!(plan.delete.is_empty());
}

#[test]
fn fewer_bases_than_the_retention_are_all_kept() {
    let plan = plan_retention(vec![base(1, 10, 15), base(2, 20, 25)], "snap-2", n(7));
    assert_eq!(ids(&plan.keep), [1, 2]);
    assert!(plan.delete.is_empty());
}

#[test]
fn the_fresh_base_is_kept_even_when_it_orders_first() {
    let bases = vec![base(1, 10, 15), base(2, 20, 25), base(9, 5, 8)];
    let plan = plan_retention(bases, "snap-9", n(2));
    assert_eq!(ids(&plan.keep), [2, 9]);
    assert_eq!(ids(&plan.delete), [1]);
}

#[test]
fn the_wal_floor_is_the_lowest_begin_lsn_of_any_remaining_base() {
    let metas: Vec<SnapshotMeta> = [base(2, 20, 25), base(3, 18, 35)]
        .into_iter()
        .map(|base| base.meta)
        .collect();
    assert_eq!(wal_floor(&metas), Some(Lsn::new(18)));
    assert_eq!(wal_floor(&[]), None);
}
