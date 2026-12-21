use super::*;

fn metric_line(out: &str, name: &str) -> Option<u64> {
    out.lines().find_map(|line| {
        line.strip_prefix(name)
            .and_then(|rest| rest.strip_prefix(' '))
            .and_then(|value| value.trim().parse().ok())
    })
}

#[test]
fn edge_write_counters_add_their_counts_and_render_as_counters() {
    let metrics = SystemMetrics::new();
    metrics.record_graph_edges_written(3);
    metrics.record_graph_edges_written(1);
    metrics.record_graph_edges_deleted(2);

    let out = metrics.to_prometheus();
    assert_eq!(
        metric_line(&out, "nodedb_graph_edges_written_total"),
        Some(4)
    );
    assert_eq!(
        metric_line(&out, "nodedb_graph_edges_deleted_total"),
        Some(2)
    );
    assert!(out.contains("# TYPE nodedb_graph_edges_written_total counter"));
    assert!(out.contains("# TYPE nodedb_graph_edges_deleted_total counter"));
}

/// Each core moves the gauges by its own change, so two cores' shares
/// add up and a shrinking share subtracts only its own difference.
#[test]
fn graph_stats_gauges_sum_every_cores_share() {
    let metrics = SystemMetrics::new();
    let zero = GraphCount::default();
    let core_a = GraphCount { nodes: 3, edges: 5 };
    let core_b = GraphCount { nodes: 2, edges: 1 };
    metrics.update_graph_stats(zero, core_a);
    metrics.update_graph_stats(zero, core_b);
    assert_eq!(metrics.graph_nodes.load(Ordering::Relaxed), 5);
    assert_eq!(metrics.graph_edges.load(Ordering::Relaxed), 6);

    let core_a_after = GraphCount { nodes: 1, edges: 2 };
    metrics.update_graph_stats(core_a, core_a_after);
    assert_eq!(metrics.graph_nodes.load(Ordering::Relaxed), 3);
    assert_eq!(metrics.graph_edges.load(Ordering::Relaxed), 3);

    let out = metrics.to_prometheus();
    assert_eq!(metric_line(&out, "nodedb_graph_nodes"), Some(3));
    assert_eq!(metric_line(&out, "nodedb_graph_edges"), Some(3));
}
