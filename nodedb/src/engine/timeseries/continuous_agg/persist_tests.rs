use super::*;
use crate::engine::timeseries::continuous_agg::fold::FoldScope;
use crate::engine::timeseries::continuous_agg::image::{decode_image, encode_image};
use crate::engine::timeseries::continuous_agg::test_support::{
    T0, ad_hoc, exact_def, exact_rows, int_drain, loaded_manager, materialized,
};

fn round_trip(mgr: &ContinuousAggregateManager) -> CaggImage {
    let bytes = encode_image(&mgr.export_image(0, 1, "metrics")).expect("encode");
    decode_image(&bytes).expect("decode")
}

#[test]
fn image_restores_buckets_and_folded_set() {
    let mut before = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    let rows = exact_rows();
    before.on_flush(0, 1, "metrics", "p1", &int_drain(&rows), T0);
    let image = round_trip(&before);

    let mut after = ContinuousAggregateManager::new();
    after.register(1, exact_def("v_1m", "metrics", "1m"));
    after.install_image(0, 1, "metrics", image);
    assert_eq!(materialized(&after, "v_1m"), ad_hoc(&rows, 60_000));
    assert!(!after.needs_fold(0, 1, "metrics", "p1", FoldScope::AtFlush));
    assert!(after.needs_fold(0, 1, "metrics", "p2", FoldScope::AtFlush));
}

#[test]
fn recreated_aggregate_ignores_stale_image() {
    let mut before = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    before.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    let image = round_trip(&before);

    let mut recreated = exact_def("v_1m", "metrics", "1m");
    recreated.incarnation = nodedb_types::Hlc::new(7, 0);
    let mut after = ContinuousAggregateManager::new();
    after.register(1, recreated);
    after.install_image(0, 1, "metrics", image);
    assert!(
        after
            .get_materialized(0, 1, "v_1m")
            .expect("registered")
            .is_empty()
    );
    assert!(after.needs_fold(0, 1, "metrics", "p1", FoldScope::AtFlush));
}

#[test]
fn snapshot_image_merges_only_disjoint_folds() {
    let rows = exact_rows();
    let mut source = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    source.on_flush(0, 1, "metrics", "old", &int_drain(&rows[..3]), T0);
    let snapshot = round_trip(&source);

    let mut target = loaded_manager(vec![exact_def("v_1m", "metrics", "1m")]);
    target.on_flush(0, 1, "metrics", "new", &int_drain(&rows[3..]), T0);
    assert_eq!(
        target.merge_snapshot_image(0, 1, "metrics", snapshot),
        vec!["v_1m"]
    );
    assert_eq!(materialized(&target, "v_1m"), ad_hoc(&rows, 60_000));

    let overlapping = round_trip(&source);
    assert!(
        target
            .merge_snapshot_image(0, 1, "metrics", overlapping)
            .is_empty()
    );
    assert_eq!(materialized(&target, "v_1m"), ad_hoc(&rows, 60_000));
}

#[test]
fn quarantined_root_takes_no_fold() {
    let mut mgr = ContinuousAggregateManager::new();
    mgr.register(1, exact_def("v_1m", "metrics", "1m"));
    mgr.quarantine_root(0, 1, "metrics");
    assert!(mgr.get_definition(0, 1, "v_1m").is_some_and(|d| d.stale));
    assert!(
        mgr.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0)
            .is_empty()
    );
}

/// A tier registered after its root loaded the image still finds its
/// entry: the image written in between carries it.
#[test]
fn late_registered_tier_finds_its_entry() {
    let rows = exact_rows();
    let mut before = loaded_manager(vec![
        exact_def("v_1m", "metrics", "1m"),
        exact_def("v_1h", "v_1m", "1h"),
    ]);
    before.on_flush(0, 1, "metrics", "p1", &int_drain(&rows), T0);
    let image = round_trip(&before);

    let mut after = ContinuousAggregateManager::new();
    after.register(1, exact_def("v_1m", "metrics", "1m"));
    after.install_image(0, 1, "metrics", image);
    let rewritten = round_trip(&after);
    assert_eq!(rewritten.entries.len(), 2, "the unclaimed entry is carried");

    after.register(1, exact_def("v_1h", "v_1m", "1h"));
    assert!(after.has_unloaded(0, 1, "metrics"));
    after.install_image(0, 1, "metrics", rewritten);
    assert_eq!(materialized(&after, "v_1h"), ad_hoc(&rows, 3_600_000));
    assert!(!after.needs_fold(0, 1, "metrics", "p1", FoldScope::AtFlush));
}

/// Once boot registered every aggregate the catalog holds, an entry of
/// an aggregate that is not registered is dropped from the image.
#[test]
fn boot_registration_drops_entries_of_dropped_aggregates() {
    let mut before = loaded_manager(vec![
        exact_def("v_1m", "metrics", "1m"),
        exact_def("gone", "metrics", "1m"),
    ]);
    before.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    let image = round_trip(&before);

    let mut after = ContinuousAggregateManager::new();
    after.register(1, exact_def("v_1m", "metrics", "1m"));
    after.install_image(0, 1, "metrics", image);
    assert_eq!(
        round_trip(&after).entries.len(),
        2,
        "carried until boot registers"
    );

    after.take_dirty_images();
    after.finish_boot_registration();
    assert!(after.image_dirty(0, 1, "metrics"));
    let pruned = round_trip(&after);
    assert_eq!(pruned.entries.len(), 1);
    assert_eq!(pruned.entries[0].def.name, "v_1m");
}

/// An entry of incarnation `Hlc::ZERO` never installs.
#[test]
fn an_unstamped_entry_never_installs() {
    let mut unstamped = exact_def("v_1m", "metrics", "1m");
    unstamped.incarnation = Hlc::ZERO;
    let mut before = loaded_manager(vec![unstamped.clone()]);
    before.on_flush(0, 1, "metrics", "p1", &int_drain(&exact_rows()), T0);
    assert!(round_trip(&before).entries.is_empty(), "never written");

    let mut after = ContinuousAggregateManager::new();
    after.register(1, unstamped);
    after.install_image(0, 1, "metrics", round_trip(&before));
    assert!(
        after
            .get_materialized(0, 1, "v_1m")
            .expect("registered")
            .is_empty()
    );
}
