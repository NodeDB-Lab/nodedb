use super::*;

/// Build a small CSR with a known triangle topology: a→b, b→c, c→a.
fn triangle_csr() -> CsrIndex {
    let memory = nodedb_mem::ScopedMemory::new(
        crate::data::executor::core_loop::test_governor(),
        nodedb_types::DatabaseId::DEFAULT,
        crate::types::TenantId::new(0),
        nodedb_mem::EngineId::Graph,
    );
    let mut csr = CsrIndex::new(memory);
    for n in ["a", "b", "c"] {
        csr.add_node(n).unwrap();
    }
    csr.add_edge("a", "e", "b").unwrap();
    csr.add_edge("b", "e", "c").unwrap();
    csr.add_edge("c", "e", "a").unwrap();
    csr.compact().unwrap();
    csr
}

/// Minimal [`AlgoParams`] carrying only the fields `run_bsp_superstep_core` reads.
fn dummy_params(damping: f64) -> AlgoParams {
    AlgoParams {
        collection: "test_coll".into(),
        damping: Some(damping),
        ..AlgoParams::default()
    }
}

fn args<'a>(
    params: &'a AlgoParams,
    owned: &'a [u32],
    superstep: u32,
    global_n: usize,
) -> BspSuperstepArgs<'a> {
    BspSuperstepArgs {
        algorithm: &GraphAlgorithm::PageRank,
        params,
        superstep,
        global_n,
        owned_vshards: owned,
        incoming_contributions: &[],
        rank_seed: &[],
        global_dangling: 0.0,
        personalization_sum: 0.0,
        system_as_of: Some(i64::MAX),
        valid_at_ms: None,
    }
}

#[test]
fn all_owned_no_ghosts_matches_single_node_superstep() {
    let csr = triangle_csr();
    // Own every vShard → no node is a ghost.
    let owned: Vec<u32> = (0..VShardId::COUNT).collect();
    let params = dummy_params(0.85);
    let seed: Vec<(String, f64)> = [("a", 0.5), ("b", 0.25), ("c", 0.25)]
        .map(|(n, r)| (n.to_string(), r))
        .to_vec();
    let mut step = args(&params, &owned, 1, 3);
    step.rank_seed = &seed;

    let res = run_bsp_superstep_core(&csr, &step).unwrap();

    // No ghost edges → nothing escapes the shard.
    assert!(res.outbound.is_empty(), "no edge should be cross-shard");
    assert_eq!(res.vertex_count, 3);
    assert_eq!(res.rank_vec.len(), 3);
    let sum: f64 = res.rank_vec.iter().sum();
    assert!((sum - 1.0).abs() < 1e-9, "rank mass conserved, got {sum}");

    // One power iteration of the ring: each node gets the base plus its
    // predecessor's damped rank.
    let rank_of = |name: &str| {
        let i = res.node_names.iter().position(|n| n == name).unwrap();
        res.rank_vec[i]
    };
    let base = 0.15 / 3.0;
    assert!((rank_of("b") - (base + 0.85 * 0.5)).abs() < 1e-12);
    assert!((rank_of("a") - (base + 0.85 * 0.25)).abs() < 1e-12);
}

#[test]
fn global_n_zero_is_count_only_no_superstep() {
    let csr = triangle_csr();
    // Exclude c's vShard so only a and b are owned — proves the count-only
    // path reports the OWNED vertex count (not the whole CSR) and still
    // emits zero rank/outbound.
    let c_vs = VShardId::from_key(b"c").as_u32();
    let owned: Vec<u32> = (0..VShardId::COUNT).filter(|&v| v != c_vs).collect();
    let params = dummy_params(0.85);
    let res = run_bsp_superstep_core(&csr, &args(&params, &owned, 0, 0)).unwrap();

    assert_eq!(res.vertex_count, 2, "owned node count (a, b) reported");
    assert_eq!(res.node_names, vec!["a".to_string(), "b".to_string()]);
    assert!(res.rank_vec.is_empty(), "no ranks computed in count phase");
    assert!(res.outbound.is_empty(), "no contributions in count phase");
    assert_eq!(res.local_delta, 0.0, "no convergence delta in count phase");
}

/// Superstep 0 sets the initial rank and scatters it. Its ghost edge
/// carries the initial rank's damped share.
#[test]
fn superstep_zero_scatters_the_initial_rank() {
    let csr = triangle_csr();
    // Exclude c's vShard → edge b→c is a ghost edge and c is not owned.
    let c_vs = VShardId::from_key(b"c").as_u32();
    let owned: Vec<u32> = (0..VShardId::COUNT).filter(|&v| v != c_vs).collect();
    let params = dummy_params(0.85);
    let res = run_bsp_superstep_core(&csr, &args(&params, &owned, 0, 3)).unwrap();

    assert_eq!(res.node_names, vec!["a".to_string(), "b".to_string()]);
    assert_eq!(res.rank_vec, vec![1.0 / 3.0, 1.0 / 3.0], "initial rank");
    assert_eq!(res.local_delta, 0.0, "superstep 0 changes no rank");
    assert_eq!(res.outbound.len(), 1, "exactly one cross-shard edge");
    let (target_vs, dst_name, contrib) = &res.outbound[0];
    assert_eq!(*target_vs, c_vs, "outbound tagged with destination vShard");
    assert_eq!(dst_name, "c");
    assert!((contrib - 0.85 / 3.0).abs() < 1e-12);
}

/// A contribution routed to a node this shard does not own is an error.
#[test]
fn an_unowned_contribution_is_refused() {
    let csr = triangle_csr();
    let c_vs = VShardId::from_key(b"c").as_u32();
    let owned: Vec<u32> = (0..VShardId::COUNT).filter(|&v| v != c_vs).collect();
    let params = dummy_params(0.85);
    let seed: Vec<(String, f64)> = vec![("a".into(), 0.5), ("b".into(), 0.5)];
    let incoming: Vec<(String, f64)> = vec![("c".into(), 0.1)];
    let mut step = args(&params, &owned, 1, 3);
    step.rank_seed = &seed;
    step.incoming_contributions = &incoming;
    assert!(run_bsp_superstep_core(&csr, &step).is_err());
}

/// An owned node with no current rank is an error, never a fresh rank.
#[test]
fn an_owned_node_without_a_rank_is_refused() {
    let csr = triangle_csr();
    let owned: Vec<u32> = (0..VShardId::COUNT).collect();
    let params = dummy_params(0.85);
    let seed: Vec<(String, f64)> = vec![("a".into(), 0.5), ("b".into(), 0.5)];
    let mut step = args(&params, &owned, 1, 3);
    step.rank_seed = &seed;
    assert!(run_bsp_superstep_core(&csr, &step).is_err());
}

#[test]
fn count_phase_reports_seed_hits() {
    let csr = triangle_csr();
    let owned: Vec<u32> = (0..VShardId::COUNT).collect();
    // Seed on "a" (weight 1.0) and "ghost" (absent) → exactly one owned hit.
    let mut seed = HashMap::new();
    seed.insert("a".to_string(), 1.0);
    seed.insert("ghost".to_string(), 1.0);
    let params = AlgoParams {
        collection: "test_coll".into(),
        damping: Some(0.85),
        personalization_vector: Some(seed),
        ..AlgoParams::default()
    };
    let res = run_bsp_superstep_core(&csr, &args(&params, &owned, 0, 0)).unwrap();
    assert_eq!(
        res.seed_hits, 1,
        "only 'a' is an owned positively-weighted seed"
    );
    assert_eq!(res.vertex_count, 3);
}

#[test]
fn personalized_run_starts_from_p_and_steps_like_a_single_node() {
    let csr = triangle_csr();
    let owned: Vec<u32> = (0..VShardId::COUNT).collect();
    // All seed mass on "a"; global sum (computed by coordinator) is 1.0.
    let mut seed_map = HashMap::new();
    seed_map.insert("a".to_string(), 1.0);
    let params = AlgoParams {
        collection: "test_coll".into(),
        damping: Some(0.85),
        personalization_vector: Some(seed_map),
        ..AlgoParams::default()
    };
    let mut prime = args(&params, &owned, 0, 3);
    prime.personalization_sum = 1.0;
    let initial = run_bsp_superstep_core(&csr, &prime).unwrap();
    let seed: Vec<(String, f64)> = initial
        .node_names
        .iter()
        .cloned()
        .zip(initial.rank_vec.iter().copied())
        .collect();

    let mut step = args(&params, &owned, 1, 3);
    step.personalization_sum = 1.0;
    step.rank_seed = &seed;
    let res = run_bsp_superstep_core(&csr, &step).unwrap();

    // Superstep 0 sets rank = p = [a:1, b:0, c:0]. One step on the ring
    // a→b→c→a with d = 0.85: only `a` gets teleport (0.15), and `a`'s
    // damped mass flows to `b`. So a = 0.15, b = 0.85, c = 0.
    let rank_of = |name: &str| -> f64 {
        let i = res
            .node_names
            .iter()
            .position(|n| n == name)
            .expect("node present");
        res.rank_vec[i]
    };
    let d = 0.85;
    assert!((rank_of("a") - (1.0 - d)).abs() < 1e-9);
    assert!((rank_of("b") - d).abs() < 1e-9);
    assert!(rank_of("c").abs() < 1e-9);
    let sum: f64 = res.rank_vec.iter().sum();
    assert!((sum - 1.0).abs() < 1e-9, "mass conserved, got {sum}");
}

/// A write that lands during a run is above the run's read cut. Every
/// superstep reads the graph as of the cut, so the run succeeds and its
/// result is the one it gives with no write.
#[test]
fn a_write_during_a_run_changes_no_superstep() {
    use crate::engine::graph::edge_store::{EdgeRef, EdgeStore, VersionStamp};
    use nodedb_types::{DatabaseId, TenantId};

    let dir = tempfile::tempdir().expect("tempdir");
    let store = EdgeStore::open(&dir.path().join("graph.redb")).expect("edge store");
    let put = |src: &str, dst: &str, ordinal: i64| {
        store
            .put_edge_version_recorded(
                EdgeRef::new(
                    DatabaseId::DEFAULT,
                    TenantId::new(0),
                    "test_coll",
                    src,
                    "e",
                    dst,
                ),
                b"",
                VersionStamp::at(ordinal),
                0,
                i64::MAX,
                true,
            )
            .expect("put edge version");
    };
    for (src, dst) in [("a", "b"), ("b", "c"), ("c", "a")] {
        put(src, dst, 10);
    }
    let cut = 15;
    let csr_at_cut = || {
        let memory = nodedb_mem::ScopedMemory::new(
            crate::data::executor::core_loop::test_governor(),
            DatabaseId::DEFAULT,
            TenantId::new(0),
            nodedb_mem::EngineId::Graph,
        );
        super::super::graph_algo::build_csr_for_collection(
            &store,
            DatabaseId::DEFAULT.as_u64(),
            0,
            "test_coll",
            None,
            &nodedb_physical::physical_plan::GraphReadScope::at_installed_cut(cut, None),
            memory,
        )
        .expect("csr as of the cut")
    };

    let owned: Vec<u32> = (0..VShardId::COUNT).collect();
    let params = dummy_params(0.85);
    let mut prime = args(&params, &owned, 0, 3);
    prime.system_as_of = Some(cut);
    let initial = run_bsp_superstep_core(&csr_at_cut(), &prime).unwrap();
    let seed: Vec<(String, f64)> = initial
        .node_names
        .iter()
        .cloned()
        .zip(initial.rank_vec.iter().copied())
        .collect();
    let mut step = args(&params, &owned, 1, 3);
    step.system_as_of = Some(cut);
    step.rank_seed = &seed;
    let before = run_bsp_superstep_core(&csr_at_cut(), &step).unwrap();

    // A write lands between supersteps, sequenced after the cut. It adds
    // a node the run's rank set does not hold.
    put("a", "z", 20);
    let after = run_bsp_superstep_core(&csr_at_cut(), &step).expect("the run succeeds");
    // The edge scan's order is unspecified, so ranks compare by name.
    let ranks = |res: &BspSuperstepResult| -> std::collections::BTreeMap<String, f64> {
        res.node_names
            .iter()
            .cloned()
            .zip(res.rank_vec.iter().copied())
            .collect()
    };
    assert_eq!(
        ranks(&after),
        ranks(&before),
        "the superstep reads the graph as of the cut"
    );
    assert!(after.outbound.is_empty());
    let sum: f64 = after.rank_vec.iter().sum();
    assert!((sum - 1.0).abs() < 1e-9, "mass conserved, got {sum}");
}
