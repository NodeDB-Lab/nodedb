use super::*;

fn op(bytes: usize) -> RedoSubRecord {
    RedoSubRecord {
        record_type: nodedb_wal::record::RecordType::Put as u32,
        payload: vec![7; bytes],
    }
}

fn record(ops: Vec<RedoSubRecord>) -> RedoRecord {
    RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    }
}

/// Every record the split writes fits the limit, and the sub-records
/// keep their order across the origin and its continuations.
#[test]
fn a_large_record_splits_under_the_limit_in_order() {
    let max = 4096;
    let ops: Vec<RedoSubRecord> = (0..40).map(|i| op(200 + i)).collect();
    let split = split_redo(&record(ops.clone()), max).expect("split");
    assert!(!split.continuations.is_empty());
    assert!(split.origin.to_bytes().expect("encode").len() <= max);
    for (index, chunk) in (1u32..).zip(&split.continuations) {
        let bytes = super::super::group::WriteGroupRecord {
            schemas: Vec::new(),
            group: super::super::group::WriteGroup::continuing(9, index),
            ops: chunk.clone(),
            redo: Some(split.metadata.clone()),
        }
        .to_bytes()
        .expect("encode");
        assert!(
            bytes.len() <= max,
            "continuation {index} is {} bytes",
            bytes.len()
        );
    }
    let rejoined: Vec<RedoSubRecord> = split
        .origin
        .ops
        .iter()
        .chain(split.continuations.iter().flatten())
        .cloned()
        .collect();
    assert_eq!(rejoined, ops);
}

#[test]
fn a_sub_record_over_the_limit_is_refused() {
    assert!(split_redo(&record(vec![op(5000)]), 4096).is_err());
}
