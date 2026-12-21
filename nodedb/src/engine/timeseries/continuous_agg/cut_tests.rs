use super::*;
use crate::engine::timeseries::continuous_agg::fold::{FoldScope, FoldTarget};
use crate::engine::timeseries::continuous_agg::refresh::RefreshSource;
use crate::engine::timeseries::continuous_agg::test_support::{
    T0, ad_hoc, exact_def, exact_rows, int_drain, loaded_manager, materialized,
};

fn manual(name: &str) -> crate::engine::timeseries::continuous_agg::ContinuousAggregateDef {
    let mut def = exact_def(name, "metrics", "1m");
    def.refresh_policy = RefreshPolicy::Manual;
    def
}

fn cut(name: &str, refresh_id: u64) -> RefreshCut {
    RefreshCut {
        aggregate: name.into(),
        incarnation: exact_def(name, "metrics", "1m").incarnation,
        refresh_id,
        periodic: false,
    }
}

fn fold(mgr: &mut ContinuousAggregateManager, partition: &str, rows: &[(i64, i64)]) {
    let drain = int_drain(rows);
    mgr.fold_into_chain(
        FoldTarget {
            database_id: 0,
            tenant_id: 1,
            root: "metrics",
            partition,
        },
        &RefreshSource::of_drain(&drain),
        FoldScope::Tick,
        T0,
    );
}

/// Two replicas flush at different moments, so their partition names
/// and splits differ. The same cut still gives the same buckets.
#[test]
fn same_cut_on_two_replicas_gives_same_rows() {
    let rows = exact_rows();
    let (before, after) = rows.split_at(5);

    let mut a = loaded_manager(vec![manual("m")]);
    a.on_flush(0, 1, "metrics", "a1", &int_drain(&before[..2]), T0);
    a.on_flush(0, 1, "metrics", "a2", &int_drain(&before[2..]), T0);
    assert_eq!(
        a.apply_cut(0, 1, "metrics", &cut("m", 7), &["a1".into(), "a2".into()]),
        CutOutcome::Applied
    );
    a.on_flush(0, 1, "metrics", "a3", &int_drain(after), T0);
    fold(&mut a, "a1", &before[..2]);
    fold(&mut a, "a2", &before[2..]);
    fold(&mut a, "a3", after);
    a.complete_cuts(0, 1, "metrics");

    let mut b = loaded_manager(vec![manual("m")]);
    b.on_flush(0, 1, "metrics", "b1", &int_drain(before), T0);
    b.apply_cut(0, 1, "metrics", &cut("m", 7), &["b1".into()]);
    fold(&mut b, "b1", before);
    b.complete_cuts(0, 1, "metrics");

    assert_eq!(materialized(&a, "m"), ad_hoc(before, 60_000));
    assert_eq!(materialized(&a, "m"), materialized(&b, "m"));
    assert_eq!(a.cut_status(0, 1, "m", 7), CutStatus::Complete);
    assert_eq!(b.cut_status(0, 1, "m", 7), CutStatus::Complete);
}

#[test]
fn a_cut_applies_once() {
    let mut mgr = loaded_manager(vec![manual("m")]);
    let live = vec!["p1".to_string()];
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &cut("m", 1), &live),
        CutOutcome::Applied
    );
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &cut("m", 1), &live),
        CutOutcome::Duplicate
    );
    assert_eq!(mgr.cut_status(0, 1, "m", 1), CutStatus::Waiting);
}

#[test]
fn periodic_slots_apply_in_order_only() {
    let mut mgr = loaded_manager(vec![manual("m")]);
    let slot = |n| RefreshCut {
        periodic: true,
        ..cut("m", n)
    };
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &slot(5), &[]),
        CutOutcome::Applied
    );
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &slot(4), &[]),
        CutOutcome::Duplicate
    );
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &slot(5), &[]),
        CutOutcome::Duplicate
    );
    assert_eq!(mgr.cut_status(0, 1, "m", 5), CutStatus::Complete);
}

/// A partition retention removes after the last cut parks its rows.
/// They reach the buckets at the next cut, not before.
#[test]
fn retention_after_a_cut_parks_until_the_next_cut() {
    let rows = exact_rows();
    let mut mgr = loaded_manager(vec![manual("m")]);
    let drain = int_drain(&rows);
    mgr.fold_into_chain(
        FoldTarget {
            database_id: 0,
            tenant_id: 1,
            root: "metrics",
            partition: "old",
        },
        &RefreshSource::of_drain(&drain),
        FoldScope::Expiring,
        T0,
    );
    assert!(materialized(&mgr, "m").is_empty(), "parked rows stay out");
    mgr.apply_cut(0, 1, "metrics", &cut("m", 1), &[]);
    assert_eq!(materialized(&mgr, "m"), ad_hoc(&rows, 60_000));
    assert_eq!(mgr.cut_status(0, 1, "m", 1), CutStatus::Complete);
}

#[test]
fn a_cut_before_registration_waits_for_its_aggregate() {
    let rows = exact_rows();
    let mut mgr = loaded_manager(vec![]);
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &cut("m", 3), &["p1".into()]),
        CutOutcome::Orphaned
    );
    mgr.register(1, manual("m"));
    mgr.install_image(0, 1, "metrics", Default::default());
    assert_eq!(
        mgr.pending_cut_partitions(0, 1, "m"),
        HashSet::from(["p1".into()])
    );
    fold(&mut mgr, "p1", &rows);
    mgr.complete_cuts(0, 1, "metrics");
    assert_eq!(mgr.cut_status(0, 1, "m", 3), CutStatus::Complete);
    assert_eq!(materialized(&mgr, "m"), ad_hoc(&rows, 60_000));
}

#[test]
fn a_cut_for_a_dropped_incarnation_is_superseded() {
    let mut recreated = manual("m");
    recreated.incarnation = nodedb_types::Hlc::new(99, 0);
    let mut mgr = loaded_manager(vec![recreated]);
    assert_eq!(
        mgr.apply_cut(0, 1, "metrics", &cut("m", 1), &["p1".into()]),
        CutOutcome::Superseded
    );
    assert!(mgr.pending_cut_partitions(0, 1, "m").is_empty());
}
