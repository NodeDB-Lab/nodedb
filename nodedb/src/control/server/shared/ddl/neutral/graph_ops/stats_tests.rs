use super::*;

#[test]
fn parallel_edges_across_cores_deduplicate_per_edge_id() {
    let mut s1 = CollectionStats::zero("edges".into());
    s1.logical_edges = vec![
        ("a".into(), "BUYS".into(), "b".into(), "p-1".into()),
        ("a".into(), "BUYS".into(), "b".into(), "p-2".into()),
    ];
    let mut s2 = CollectionStats::zero("edges".into());
    s2.logical_edges = vec![("a".into(), "BUYS".into(), "b".into(), "p-1".into())];
    let agg = aggregate_by_collection(vec![s1, s2]);
    assert_eq!(agg.len(), 1);
    assert_eq!(agg[0].edge_count, 2);
    assert_eq!(agg[0].distinct_node_count, 2);
    assert_eq!(agg[0].labels, vec![("BUYS".to_string(), 2)]);
}
