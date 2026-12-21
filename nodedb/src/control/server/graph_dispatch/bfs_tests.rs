use super::*;

#[test]
fn a_capped_level_is_admitted_in_name_order() {
    let mut visited: HashSet<String> = ["a".to_string()].into_iter().collect();
    let candidates = ["z", "m", "a", "b", "m"].map(str::to_string).to_vec();
    let next = admit_by_name(candidates, &mut visited, 1, 3);
    assert_eq!(next, vec!["b", "m"]);
    assert!(visited.contains("b") && visited.contains("m") && !visited.contains("z"));
}
