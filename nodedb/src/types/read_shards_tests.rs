use super::*;

#[test]
fn a_vshard_noted_twice_is_held_once() {
    let mut shards = ReadShards::single(VShardId::new(3));
    shards.note(VShardId::new(3));
    shards.note(VShardId::new(1_000));
    assert_eq!(
        shards.iter().collect::<Vec<_>>(),
        vec![VShardId::new(3), VShardId::new(1_000)]
    );
    assert!(!shards.contains(VShardId::new(6)));
}

#[test]
fn merging_unions_the_vshards() {
    let mut shards = ReadShards::single(VShardId::new(64));
    shards.merge(&ReadShards::single(VShardId::new(63)));
    assert_eq!(shards.to_wire(), vec![63, 64]);
    assert!(ReadShards::new().is_empty());
}

#[test]
fn vshards_survive_the_wire() {
    let mut shards = ReadShards::single(VShardId::new(3));
    shards.note(VShardId::new(1_023));
    assert_eq!(ReadShards::from_wire(&shards.to_wire()), shards);
    assert_eq!(ReadShards::from_wire(&[5_000]), ReadShards::new());
}
