use super::*;

fn path_in_state(field: &str, state: RegisteredIndexState) -> IndexPath {
    IndexPath {
        state,
        ..IndexPath::new(field)
    }
}

#[test]
fn building_path_is_not_a_range_index() {
    let paths = [path_in_state("score", RegisteredIndexState::Building)];
    assert!(!has_plain_ready_index(&paths, "score"));
}

#[test]
fn ready_path_beside_a_building_path_is_a_range_index() {
    let paths = [
        path_in_state("score", RegisteredIndexState::Building),
        path_in_state("score", RegisteredIndexState::Ready),
    ];
    assert!(has_plain_ready_index(&paths, "score"));
}

#[test]
fn only_the_ready_path_counts_when_the_building_path_is_listed_last() {
    let paths = [
        path_in_state("score", RegisteredIndexState::Ready),
        path_in_state("score", RegisteredIndexState::Building),
    ];
    assert!(has_plain_ready_index(&paths, "score"));
    assert!(!has_plain_ready_index(&paths, "other"));
}
