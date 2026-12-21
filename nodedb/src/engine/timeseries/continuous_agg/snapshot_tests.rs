use super::*;
use crate::engine::timeseries::continuous_agg::test_support::exact_def;

#[test]
fn a_rewrite_keeps_the_newest_ordinal_per_aggregate() {
    let mut mgr = ContinuousAggregateManager::new();
    mgr.note_rewritten(0, 1, "metrics", "v_1m", 9);
    mgr.note_rewritten(0, 1, "metrics", "v_1m", 4);
    mgr.note_rewritten(0, 1, "metrics", "v_1h", 2);
    assert_eq!(mgr.rewritten_at(0, 1, "metrics", "v_1m"), Some(9));
    assert_eq!(mgr.rewritten_at(0, 1, "metrics", "v_1h"), Some(2));
    assert_eq!(mgr.rewritten_at(0, 1, "other", "v_1m"), None);
    let root = (0, 1, "metrics".to_string());
    assert_eq!(mgr.rewritten_view(&root), vec![("v_1h", 2), ("v_1m", 9)]);
    mgr.merge_rewritten(&root, vec![("v_1h".into(), 5), ("v_1m".into(), 1)]);
    assert_eq!(mgr.rewritten_view(&root), vec![("v_1h", 5), ("v_1m", 9)]);
}

#[test]
fn a_chain_path_runs_from_the_root_tier_to_the_target() {
    let mut mgr = ContinuousAggregateManager::new();
    mgr.register(1, exact_def("v_1m", "metrics", "1m"));
    mgr.register(1, exact_def("v_1h", "v_1m", "1h"));
    assert_eq!(
        mgr.chain_path(0, 1, "v_1h"),
        Some(vec!["v_1m".to_string(), "v_1h".to_string()])
    );
    assert_eq!(mgr.chain_path(0, 1, "missing"), None);
}
