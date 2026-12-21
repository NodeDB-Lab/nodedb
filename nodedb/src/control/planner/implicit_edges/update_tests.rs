use super::*;

fn scanned(surrogate: u32, label: Option<&str>) -> ScannedEdge {
    ScannedEdge {
        surrogate,
        from: "a".to_string(),
        to: "b".to_string(),
        label: label.map(str::to_string),
        weight: None,
    }
}

#[test]
fn documents_with_one_triple_own_distinct_edges() {
    let first = scanned_identity(&scanned(1, None));
    let second = scanned_identity(&scanned(2, None));
    assert_eq!(first.0, second.0);
    assert_eq!(first.1, second.1);
    assert_eq!(first.2, second.2);
    assert_ne!(first, second);
    assert_eq!(first, scanned_identity(&scanned(1, Some("edge"))));
}

#[test]
fn apply_override_semantics() {
    assert_eq!(
        apply_override(&FieldUpdate::Unchanged, Some("a")),
        Some("a".to_string())
    );
    assert_eq!(
        apply_override(&FieldUpdate::Set("b".to_string()), Some("a")),
        Some("b".to_string())
    );
    assert_eq!(apply_override(&FieldUpdate::Cleared, Some("a")), None);
}
