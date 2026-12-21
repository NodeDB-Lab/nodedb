use super::*;

#[test]
fn underflow_grouping_ignores_the_scope() {
    let first = StorageBytesUnderflow {
        counter: "sparse",
        database_id: 1,
        tenant_id: 2,
        collection: Some("a"),
        held: 5,
        removed: 9,
    };
    let second = StorageBytesUnderflow {
        database_id: 7,
        collection: Some("b"),
        held: 0,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "counter=sparse");
}

#[test]
fn residue_grouping_keys_counter_and_scope() {
    let first = StorageBytesResidue {
        counter: "graph",
        scope: "tenant",
        database_id: 1,
        tenant_id: 2,
        collection: "a",
        bytes: 10,
    };
    let second = StorageBytesResidue {
        collection: "z",
        bytes: 99,
        ..first
    };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "counter=graph;scope=tenant");
}

#[test]
fn sample_failure_grouping_keys_the_cause() {
    let ctx = StorageBytesSampleFailed {
        error_class: "deadline",
    };
    assert_eq!(ctx.grouping_key(), "cause=deadline");
}

#[test]
fn peer_skip_grouping_keys_the_cause() {
    let first = StorageSharePeerSkipped {
        peer: 2,
        error_class: "dispatch",
    };
    let second = StorageSharePeerSkipped { peer: 3, ..first };
    assert_eq!(first.grouping_key(), second.grouping_key());
    assert_eq!(first.grouping_key(), "cause=dispatch");
}
