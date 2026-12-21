use super::*;

#[test]
fn a_vshard_read_twice_is_noted_once() {
    let mut log = ShardReadLog::new();
    log.note([3, 4]);
    log.note([3]);
    assert_eq!(
        log.vshards().iter().copied().collect::<Vec<_>>(),
        vec![3, 4]
    );
}

#[test]
fn merging_unions_the_vshards() {
    let mut left = ShardReadLog::new();
    left.note([1]);
    let mut right = ShardReadLog::new();
    right.note([1, 2]);
    left.merge(right);
    assert_eq!(
        left.vshards().iter().copied().collect::<Vec<_>>(),
        vec![1, 2]
    );
}
