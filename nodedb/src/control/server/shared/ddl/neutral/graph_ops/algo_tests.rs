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
