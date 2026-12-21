use super::*;

#[test]
fn a_side_reach_keeps_only_its_qualifiers() {
    let reach = StarReach::Sides(vec!["r".into()]);
    assert!(reach.reaches("r.k"));
    assert!(!reach.reaches("l.id"));
    assert!(!reach.reaches("k"));
    assert_eq!(reach.display_name("r.k"), "k");
    assert!(StarReach::WholeRow.reaches("l.id"));
    assert_eq!(StarReach::WholeRow.display_name("l.id"), "l.id");
}
