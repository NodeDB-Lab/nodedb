// SPDX-License-Identifier: Apache-2.0

use std::collections::HashMap;

use super::*;

#[test]
fn algorithm_names() {
    assert_eq!(GraphAlgorithm::PageRank.name(), "pagerank");
    assert_eq!(GraphAlgorithm::Wcc.name(), "wcc");
    assert_eq!(GraphAlgorithm::KCore.name(), "kcore");
}

#[test]
fn iterative_algorithms() {
    assert!(GraphAlgorithm::PageRank.is_iterative());
    assert!(GraphAlgorithm::LabelPropagation.is_iterative());
    assert!(GraphAlgorithm::Louvain.is_iterative());
    assert!(!GraphAlgorithm::Wcc.is_iterative());
    assert!(!GraphAlgorithm::Sssp.is_iterative());
}

#[test]
fn result_schema_columns() {
    let schema = GraphAlgorithm::PageRank.result_schema();
    assert_eq!(schema.len(), 2);
    assert_eq!(schema[0], ("node_id", AlgoColumnType::Text));
    assert_eq!(schema[1], ("rank", AlgoColumnType::Float64));
}

#[test]
fn louvain_schema_has_three_columns() {
    let schema = GraphAlgorithm::Louvain.result_schema();
    assert_eq!(schema.len(), 3);
}

#[test]
fn params_defaults() {
    let p = AlgoParams::default();
    assert_eq!(p.damping_factor(), 0.85);
    assert_eq!(p.iterations(20), 20);
    assert_eq!(p.convergence_tolerance(), 1e-7);
    assert_eq!(p.louvain_resolution(), 1.0);
}

#[test]
fn params_clamping_and_non_finite_defense() {
    let p = AlgoParams {
        damping: Some(2.0),
        tolerance: Some(-1.0),
        resolution: Some(0.0),
        ..Default::default()
    };
    assert_eq!(p.damping_factor(), 0.85);
    assert_eq!(p.convergence_tolerance(), 1e-7);
    assert_eq!(p.louvain_resolution(), 1.0);

    let edge_damping_lo = AlgoParams {
        damping: Some(0.005),
        ..Default::default()
    };
    assert_eq!(edge_damping_lo.damping_factor(), 0.005);
    let edge_damping_hi = AlgoParams {
        damping: Some(0.999),
        ..Default::default()
    };
    assert_eq!(edge_damping_hi.damping_factor(), 0.999);

    let non_finite = AlgoParams {
        damping: Some(f64::NAN),
        tolerance: Some(f64::INFINITY),
        resolution: Some(f64::INFINITY),
        ..Default::default()
    };
    assert_eq!(non_finite.damping_factor(), 0.85);
    assert_eq!(non_finite.convergence_tolerance(), 1e-7);
    assert_eq!(non_finite.louvain_resolution(), 1.0);
}

#[test]
fn params_validate_accepts_valid_and_rejects_invalid() {
    let ok_pr = AlgoParams {
        damping: Some(0.85),
        tolerance: Some(1e-6),
        max_iterations: Some(50),
        personalization_vector: Some(HashMap::from([("a".into(), 1.0), ("b".into(), 0.0)])),
        ..Default::default()
    };
    assert!(ok_pr.validate(GraphAlgorithm::PageRank).is_ok());

    let bad_pr_overflow = AlgoParams {
        personalization_vector: Some(HashMap::from([
            ("a".into(), f64::MAX),
            ("b".into(), f64::MAX),
        ])),
        ..Default::default()
    };
    assert!(bad_pr_overflow.validate(GraphAlgorithm::PageRank).is_err());

    let bad_dir = AlgoParams {
        direction: Some("diagonal".into()),
        ..Default::default()
    };
    assert!(bad_dir.validate(GraphAlgorithm::Degree).is_err());
    assert!(
        AlgoParams {
            direction: Some("out".into()),
            ..Default::default()
        }
        .validate(GraphAlgorithm::Degree)
        .is_ok()
    );
}

#[test]
fn params_serde_roundtrip() {
    let p = AlgoParams {
        collection: "users".into(),
        damping: Some(0.9),
        max_iterations: Some(30),
        source_node: Some("alice".into()),
        ..Default::default()
    };
    let json = sonic_rs::to_string(&p).unwrap();
    let p2: AlgoParams = sonic_rs::from_str(&json).unwrap();
    assert_eq!(p2.collection, "users");
    assert_eq!(p2.damping, Some(0.9));
    assert_eq!(p2.max_iterations, Some(30));
    assert_eq!(p2.source_node, Some("alice".into()));
}

#[test]
fn a_source_node_goes_with_sssp_and_only_with_sssp() {
    let sourced = AlgoParams {
        source_node: Some("a".into()),
        ..Default::default()
    };
    assert!(sourced.validate(GraphAlgorithm::Sssp).is_ok());
    assert!(sourced.validate(GraphAlgorithm::Wcc).is_err());
    let bare = AlgoParams::default();
    assert!(bare.validate(GraphAlgorithm::Sssp).is_err());
    assert!(bare.validate(GraphAlgorithm::Wcc).is_ok());
}
