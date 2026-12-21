use super::*;

#[test]
fn round_robin_distributes_evenly() {
    let router = VShardRouter::round_robin(4);
    for core in 0..4 {
        let count = router.shards_on_core(core);
        // 1024 / 4 = 256 per core.
        assert_eq!(count, 256, "core {core} has {count} shards, expected 256");
    }
}

#[test]
fn resolve_returns_correct_core() {
    let router = VShardRouter::round_robin(4);
    assert_eq!(router.resolve(VShardId::new(0)), Some(0));
    assert_eq!(router.resolve(VShardId::new(1)), Some(1));
    assert_eq!(router.resolve(VShardId::new(4)), Some(0));
}

#[test]
fn all_vshards_routed() {
    let router = VShardRouter::round_robin(8);
    for i in 0..VShardId::COUNT {
        assert!(router.resolve(VShardId::new(i)).is_some());
    }
}
