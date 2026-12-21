use super::*;

fn parents(pairs: &[(&str, &str)]) -> Parents {
    pairs
        .iter()
        .map(|(child, parent)| (child.to_string(), parent.to_string()))
        .collect()
}

#[test]
fn a_path_joins_both_sides_at_the_meeting_node() {
    let fwd = parents(&[("a", "a"), ("b", "a")]);
    let bwd = parents(&[("d", "d"), ("c", "d"), ("b", "c")]);
    assert_eq!(reconstruct("b", &fwd, &bwd), vec!["a", "b", "c", "d"]);
}

#[test]
fn a_path_longer_than_max_depth_is_no_path() {
    let path = || ["a", "b", "c"].map(str::to_string).to_vec();
    assert!(within_depth(path(), 1).is_empty());
    assert_eq!(within_depth(path(), 2), path());
}

#[test]
fn a_level_relaxes_in_name_order() {
    let mut this = parents(&[("a", "a")]);
    let other = parents(&[("d", "d"), ("b", "d"), ("z", "d")]);
    let triples = vec![
        ("a".to_string(), "L".to_string(), "z".to_string()),
        ("a".to_string(), "L".to_string(), "b".to_string()),
    ];
    let (next, meeting) = relax_level(triples, &mut this, &other);
    assert_eq!(meeting.as_deref(), Some("b"));
    assert_eq!(next, vec!["b"]);
}
