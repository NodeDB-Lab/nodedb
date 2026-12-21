use super::*;

#[test]
fn a_group_with_a_reachable_majority_passes() {
    let active = BTreeSet::from([1, 2]);
    assert!(quorum_error(4, &[1, 2, 3], &active).is_none());
}

#[test]
fn a_group_without_a_reachable_majority_names_its_unreachable_voters() {
    let active = BTreeSet::from([1]);
    match quorum_error(4, &[3, 1, 2], &active) {
        Some(Error::GroupQuorumUnavailable {
            group_id,
            voters,
            unreachable,
        }) => {
            assert_eq!(group_id, 4);
            assert_eq!(voters, vec![1, 2, 3]);
            assert_eq!(unreachable, vec![2, 3]);
        }
        other => panic!("expected GroupQuorumUnavailable, got {other:?}"),
    }
}

#[test]
fn half_of_an_even_voter_set_is_not_a_majority() {
    let active = BTreeSet::from([1, 2]);
    assert!(quorum_error(4, &[1, 2, 3, 4], &active).is_some());
}
