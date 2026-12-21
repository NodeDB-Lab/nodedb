use super::*;
use crate::engine::graph::csr::CsrIndex;
use crate::engine::graph::test_support::test_scoped_memory;

fn make_snapshot() -> Arc<CsrSnapshot> {
    let mut csr = CsrIndex::new(test_scoped_memory());
    for i in 0..100 {
        csr.add_edge(&format!("n{i}"), "L", &format!("n{}", (i + 1) % 100))
            .unwrap();
    }
    Arc::new(CsrSnapshot::from_csr(&mut csr).expect("snapshot"))
}

#[test]
fn compute_partitions_basic() {
    let config = ParallelConfig {
        num_threads: 4,
        min_partition_size: 10,
    };
    let parts = compute_partitions(100, &config);
    assert_eq!(parts.len(), 4);

    // All ranges should cover [0, 100).
    assert_eq!(parts[0].start, 0);
    assert_eq!(parts.last().unwrap().end, 100);

    // No gaps.
    for w in parts.windows(2) {
        assert_eq!(w[0].end, w[1].start);
    }

    // Total coverage.
    let total: usize = parts.iter().map(|r| r.len()).sum();
    assert_eq!(total, 100);
}

#[test]
fn compute_partitions_small_graph() {
    let config = ParallelConfig {
        num_threads: 8,
        min_partition_size: 100,
    };
    // Only 50 nodes — min_partition_size prevents 8 partitions.
    let parts = compute_partitions(50, &config);
    assert!(parts.len() <= 1);
}

#[test]
fn compute_partitions_empty() {
    let parts = compute_partitions(0, &ParallelConfig::default());
    assert!(parts.is_empty());
}

#[test]
fn parallel_map_degree() {
    let snap = make_snapshot();
    let config = ParallelConfig {
        num_threads: 4,
        min_partition_size: 10,
    };

    let degrees: Vec<usize> = parallel_map(&snap, &config, |node, s| s.out_degree_raw(node));

    assert_eq!(degrees.len(), 100);
    // Each node has out-degree 1 in a 100-node ring.
    for &d in &degrees {
        assert_eq!(d, 1);
    }
}

#[test]
fn parallel_reduce_edge_count() {
    let snap = make_snapshot();
    let config = ParallelConfig {
        num_threads: 4,
        min_partition_size: 10,
    };

    let total_edges: usize = parallel_reduce(
        &snap,
        &config,
        |range, s| {
            let mut count = 0;
            for node in range.start..range.end {
                count += s.out_degree_raw(node);
            }
            count
        },
        |partials| partials.into_iter().sum(),
    );

    assert_eq!(total_edges, 100);
}

#[test]
fn parallel_map_single_thread() {
    let snap = make_snapshot();
    let config = ParallelConfig {
        num_threads: 1,
        min_partition_size: 1,
    };

    let degrees: Vec<usize> = parallel_map(&snap, &config, |node, s| s.out_degree_raw(node));

    assert_eq!(degrees.len(), 100);
}

#[test]
fn parallel_map_preserves_order() {
    let snap = make_snapshot();
    let config = ParallelConfig {
        num_threads: 4,
        min_partition_size: 10,
    };

    // Map node_id → node_id to verify ordering.
    let ids: Vec<u32> = parallel_map(&snap, &config, |node, _| node);

    for (i, &id) in ids.iter().enumerate() {
        assert_eq!(id, i as u32, "order mismatch at index {i}");
    }
}
