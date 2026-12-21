use super::*;

#[test]
fn vshards_spread_round_robin() {
    assert_eq!(core_for_vshard(VShardId::new(0), 4), 0);
    assert_eq!(core_for_vshard(VShardId::new(5), 4), 1);
    assert_eq!(core_for_vshard(VShardId::new(7), 0), 0);
}
