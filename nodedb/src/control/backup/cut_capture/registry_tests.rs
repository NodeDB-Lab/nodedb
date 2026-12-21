use super::*;

#[test]
fn only_the_first_barrier_of_a_request_captures() {
    let captures = CutCaptures::new();
    assert!(captures.first_barrier(7, 1));
    assert!(!captures.first_barrier(7, 1));
    assert!(captures.first_barrier(7, 2));
    assert!(captures.first_barrier(8, 1));
}

#[test]
fn take_all_returns_one_request_and_removes_it() {
    let captures = CutCaptures::new();
    let one = GroupCapture::Taken {
        tenants: vec![(1, vec![1])],
        barrier_index: 5,
    };
    captures.park(7, 1, one.clone());
    captures.park(7, 2, GroupCapture::Failed("x".into()));
    captures.park(
        8,
        1,
        GroupCapture::Taken {
            tenants: Vec::new(),
            barrier_index: 6,
        },
    );
    let mut taken = captures.take_all(7);
    taken.sort_by_key(|(group, _)| *group);
    assert_eq!(taken, vec![(1, one), (2, GroupCapture::Failed("x".into()))]);
    assert!(captures.take_all(7).is_empty());
    assert_eq!(captures.take_all(8).len(), 1);
}
