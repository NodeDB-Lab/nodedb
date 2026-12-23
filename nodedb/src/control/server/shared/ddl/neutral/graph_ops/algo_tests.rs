use super::*;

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
    let err = validate_resolution(GraphAlgorithm::LabelPropagation, Some(1.0)).unwrap_err();
    assert_eq!(err.sqlstate, "22023");
    assert!(err.message.contains("LOUVAIN"), "{}", err.message);
}

#[test]
fn louvain_resolution_requires_positive_finite_number() {
    assert!(validate_resolution(GraphAlgorithm::Louvain, Some(0.5)).is_ok());
    assert!(validate_resolution(GraphAlgorithm::Louvain, None).is_ok());
    for bad in [0.0, -1.0, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let err = validate_resolution(GraphAlgorithm::Louvain, Some(bad)).unwrap_err();
        assert_eq!(err.sqlstate, "22023");
        assert!(
            err.message.contains("positive finite"),
            "{bad}: {}",
            err.message
        );
    }
}
