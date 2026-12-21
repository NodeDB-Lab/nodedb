use super::*;

/// Build a small CSR with a chain a->b->c and a separate z node/edge z->w.
fn two_component_csr() -> CsrIndex {
    let memory = nodedb_mem::ScopedMemory::new(
        crate::data::executor::core_loop::test_governor(),
        nodedb_types::DatabaseId::DEFAULT,
        crate::types::TenantId::new(0),
        nodedb_mem::EngineId::Graph,
    );
    let mut csr = CsrIndex::new(memory);
    csr.add_edge("a", "e", "b").unwrap();
    csr.add_edge("b", "e", "c").unwrap();
    csr.add_edge("z", "e", "w").unwrap();
    csr.compact().unwrap();
    csr
}

#[test]
fn all_owned_single_chain_one_local_root() {
    let csr = two_component_csr();
    let owned: Vec<u32> = (0..VShardId::COUNT).collect();
    let res = run_wcc_superstep_core(&csr, &owned);

    assert_eq!(res.vertex_count, 5);
    assert!(res.boundary_edges.is_empty(), "no ghosts when all owned");

    let labels: HashMap<&str, &str> = res
        .node_labels
        .iter()
        .map(|(n, r)| (n.as_str(), r.as_str()))
        .collect();
    // Chain a-b-c shares the min name "a" as its local root.
    assert_eq!(labels["a"], "a");
    assert_eq!(labels["b"], "a");
    assert_eq!(labels["c"], "a");
    // z-w component shares min name "w" (w < z).
    assert_eq!(labels["z"], "w");
    assert_eq!(labels["w"], "w");
}

#[test]
fn ghost_destination_recorded_as_boundary_edge() {
    let csr = two_component_csr();
    // Exclude c's vShard → edge b->c becomes a ghost edge, c is not owned.
    let c_vs = VShardId::from_key(b"c").as_u32();
    let owned: Vec<u32> = (0..VShardId::COUNT).filter(|&v| v != c_vs).collect();
    let res = run_wcc_superstep_core(&csr, &owned);

    // c excluded from owned set.
    let names: HashSet<&str> = res.node_labels.iter().map(|(n, _)| n.as_str()).collect();
    assert!(!names.contains("c"));

    // b->c is the only ghost edge from an owned node.
    assert_eq!(res.boundary_edges.len(), 1);
    assert_eq!(res.boundary_edges[0], ("b".to_string(), "c".to_string()));
}

#[test]
fn no_owned_nodes_is_empty() {
    let csr = two_component_csr();
    // Own no vShards → no owned nodes.
    let res = run_wcc_superstep_core(&csr, &[]);
    assert_eq!(res.vertex_count, 0);
    assert!(res.node_labels.is_empty());
    assert!(res.boundary_edges.is_empty());
}
