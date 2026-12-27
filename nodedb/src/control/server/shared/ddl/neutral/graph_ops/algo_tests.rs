use std::collections::HashMap;

use super::*;
use crate::engine::graph::algo::AlgoParams;
use nodedb_graph::params::{MAX_ITERATIONS_CAP, MAX_SAMPLE_CAP};

#[test]
fn community_resolves_to_label_propagation() {
    assert!(matches!(
        resolve_algorithm("COMMUNITY").unwrap(),
        GraphAlgorithm::LabelPropagation
    ));
}

#[test]
fn label_propagation_alias_resolves_to_label_propagation() {
    assert!(matches!(
        resolve_algorithm("LABEL_PROPAGATION").unwrap(),
        GraphAlgorithm::LabelPropagation
    ));
}

#[test]
fn unknown_algorithm_is_rejected() {
    assert!(resolve_algorithm("NOPE").is_err());
}

#[test]
fn resolution_is_rejected_for_non_louvain_algorithms() {
    let params = AlgoParams {
        resolution: Some(1.0),
        ..Default::default()
    };
    let err = validate_algo_params(GraphAlgorithm::LabelPropagation, &params).unwrap_err();
    assert_eq!(err.sqlstate, "22023");
    assert!(err.message.contains("LOUVAIN"), "{}", err.message);
}

#[test]
fn louvain_resolution_requires_positive_finite_number() {
    assert!(
        validate_algo_params(
            GraphAlgorithm::Louvain,
            &AlgoParams {
                resolution: Some(0.5),
                ..Default::default()
            }
        )
        .is_ok()
    );
    assert!(validate_algo_params(GraphAlgorithm::Louvain, &AlgoParams::default()).is_ok());
    for bad in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let params = AlgoParams {
            resolution: Some(bad),
            ..Default::default()
        };
        let err = validate_algo_params(GraphAlgorithm::Louvain, &params).unwrap_err();
        assert_eq!(err.sqlstate, "22023");
        assert!(
            err.message.contains("positive finite"),
            "{bad}: {}",
            err.message
        );
    }
}

#[test]
fn sample_zero_above_cap_and_wrong_algo_are_rejected() {
    for algo in [
        GraphAlgorithm::Betweenness,
        GraphAlgorithm::Closeness,
        GraphAlgorithm::Harmonic,
    ] {
        assert!(validate_algo_params(algo, &AlgoParams::default()).is_ok());
        assert!(
            validate_algo_params(
                algo,
                &AlgoParams {
                    sample_size: Some(1),
                    ..Default::default()
                }
            )
            .is_ok()
        );
        assert!(
            validate_algo_params(
                algo,
                &AlgoParams {
                    sample_size: Some(MAX_SAMPLE_CAP),
                    ..Default::default()
                }
            )
            .is_ok()
        );
    }
    let zero_err = validate_algo_params(
        GraphAlgorithm::Betweenness,
        &AlgoParams {
            sample_size: Some(0),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(zero_err.sqlstate, "22023");
    assert!(
        zero_err.message.contains("at least 1"),
        "{}",
        zero_err.message
    );

    let over_err = validate_algo_params(
        GraphAlgorithm::Betweenness,
        &AlgoParams {
            sample_size: Some(MAX_SAMPLE_CAP + 1),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(over_err.sqlstate, "22023");

    let wrong_algo = validate_algo_params(
        GraphAlgorithm::PageRank,
        &AlgoParams {
            sample_size: Some(10),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(wrong_algo.sqlstate, "22023");
}

#[test]
fn mode_validation_checks_triangles_diameter_and_other_algorithms() {
    for (algo, ok_modes, bad_mode) in [
        (GraphAlgorithm::Triangles, ["global", "PER_NODE"], "EXACT"),
        (GraphAlgorithm::Diameter, ["exact", "APPROXIMATE"], "GLOBAL"),
    ] {
        assert!(validate_algo_params(algo, &AlgoParams::default()).is_ok());
        for m in ok_modes {
            assert!(
                validate_algo_params(
                    algo,
                    &AlgoParams {
                        mode: Some(m.into()),
                        ..Default::default()
                    }
                )
                .is_ok()
            );
        }
        let err = validate_algo_params(
            algo,
            &AlgoParams {
                mode: Some(bad_mode.into()),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.sqlstate, "22023");
    }

    let other_err = validate_algo_params(
        GraphAlgorithm::PageRank,
        &AlgoParams {
            mode: Some("EXACT".into()),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(other_err.sqlstate, "22023");
}

#[test]
fn damping_tolerance_direction_iterations_source_and_personalization_validated() {
    for bad in [0.0, 1.0, -0.5, 1.5, f64::NAN, f64::INFINITY] {
        let err = validate_algo_params(
            GraphAlgorithm::PageRank,
            &AlgoParams {
                damping: Some(bad),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.sqlstate, "22023");
    }
    let err = validate_algo_params(
        GraphAlgorithm::Wcc,
        &AlgoParams {
            damping: Some(0.85),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    for bad in [0.0, -1e-6, f64::NAN, f64::INFINITY] {
        let err = validate_algo_params(
            GraphAlgorithm::PageRank,
            &AlgoParams {
                tolerance: Some(bad),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.sqlstate, "22023");
    }
    let err = validate_algo_params(
        GraphAlgorithm::Wcc,
        &AlgoParams {
            tolerance: Some(1e-5),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    for ok_dir in ["in", "OUT", "both"] {
        assert!(
            validate_algo_params(
                GraphAlgorithm::Degree,
                &AlgoParams {
                    direction: Some(ok_dir.into()),
                    ..Default::default()
                }
            )
            .is_ok()
        );
    }
    let err = validate_algo_params(
        GraphAlgorithm::Degree,
        &AlgoParams {
            direction: Some("sideways".into()),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");
    let err = validate_algo_params(
        GraphAlgorithm::PageRank,
        &AlgoParams {
            direction: Some("in".into()),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    for bad_iter in [0, MAX_ITERATIONS_CAP + 1] {
        let err = validate_algo_params(
            GraphAlgorithm::PageRank,
            &AlgoParams {
                max_iterations: Some(bad_iter),
                ..Default::default()
            },
        )
        .unwrap_err();
        assert_eq!(err.sqlstate, "22023");
    }
    let err = validate_algo_params(
        GraphAlgorithm::Wcc,
        &AlgoParams {
            max_iterations: Some(10),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    let err = validate_algo_params(
        GraphAlgorithm::PageRank,
        &AlgoParams {
            source_node: Some("a".into()),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    let mut neg_seed = HashMap::new();
    neg_seed.insert("a".into(), -1.0);
    let err = validate_algo_params(
        GraphAlgorithm::PageRank,
        &AlgoParams {
            personalization_vector: Some(neg_seed),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    let mut ok_seed = HashMap::new();
    ok_seed.insert("a".into(), 1.0);
    let err = validate_algo_params(
        GraphAlgorithm::Wcc,
        &AlgoParams {
            personalization_vector: Some(ok_seed),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(err.sqlstate, "22023");

    let empty_err = validate_algo_params(
        GraphAlgorithm::Wcc,
        &AlgoParams {
            personalization_vector: Some(HashMap::new()),
            ..Default::default()
        },
    )
    .unwrap_err();
    assert_eq!(empty_err.sqlstate, "22023");
}
