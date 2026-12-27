use super::*;
use nodedb_physical::physical_plan::RegisteredIndex;

fn spec(predicate: Option<&str>) -> RegisteredIndex {
    RegisteredIndex {
        name: "idx_active".into(),
        path: "$.email".into(),
        unique: true,
        case_insensitive: false,
        state: RegisteredIndexState::Ready,
        predicate: predicate.map(str::to_string),
    }
}

#[test]
fn a_parsable_predicate_makes_a_partial_index() {
    let path = IndexPath::from_registered(&spec(Some("active = true"))).expect("parses");
    assert!(path.predicate.is_some());
    assert!(path.unique);
}

#[test]
fn no_predicate_makes_a_full_index() {
    let path = IndexPath::from_registered(&spec(None)).expect("full index");
    assert!(path.predicate.is_none());
}

#[test]
fn a_predicate_that_does_not_parse_leaves_the_index_out() {
    assert!(IndexPath::from_registered(&spec(Some("active = ("))).is_none());
}
