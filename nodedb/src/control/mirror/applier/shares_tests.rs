use super::*;
use crate::control::wal_replication::types::RetentionOp;

fn bind(candidates: &[u32]) -> ReplicatedEntry {
    ReplicatedEntry::new(
        1,
        1400,
        2,
        ReplicatedWrite::SurrogateBind {
            collection: "docs".into(),
            binds: candidates
                .iter()
                .map(|candidate| (candidate.to_le_bytes().to_vec(), *candidate))
                .collect(),
        },
    )
}

#[test]
fn a_floor_covers_the_mark_and_each_bind() {
    let entries = [bind(&[3, 90]), bind(&[7])];
    assert_eq!(surrogate_floor(10, entries.iter()), 90);
    assert_eq!(surrogate_floor(500, entries.iter()), 500);
}

/// One source group's drop lands in each mirror group its vShards reach, at
/// one decision. A re-proposal derives the same keys.
#[test]
fn a_retention_drop_splits_along_the_mirror_groups() {
    let entry = ReplicatedEntry::new(
        1,
        1400,
        0,
        ReplicatedWrite::RetentionDrop {
            op: RetentionOp::TimeseriesPartitions {
                collection: "metrics".into(),
                max_age_ms: 5,
                decided_ms: 100,
            },
            vshards: vec![0, 1, 2, 3],
        },
    );
    let group_of = |vshard: u32| Ok(u64::from(vshard % 2) + 1);
    let shares = split_by_mirror_group(&entry, group_of).expect("split");
    assert_eq!(shares.len(), 2);
    let again = split_by_mirror_group(&entry, group_of).expect("split");
    for (share, repeat) in shares.iter().zip(&again) {
        assert_eq!(share.idempotency_key, repeat.idempotency_key);
        let ReplicatedWrite::RetentionDrop { op, vshards } = &share.write else {
            panic!("a share stays a drop");
        };
        assert!(vshards.contains(&share.vshard_id));
        assert!(matches!(
            op,
            RetentionOp::TimeseriesPartitions {
                decided_ms: 100,
                ..
            }
        ));
    }
    assert_ne!(shares[0].idempotency_key, shares[1].idempotency_key);
}

#[test]
fn a_drop_in_one_group_stays_whole() {
    let entry = ReplicatedEntry::new(
        1,
        1400,
        0,
        ReplicatedWrite::RetentionDrop {
            op: RetentionOp::ContinuousAggregates { decided_ms: 100 },
            vshards: vec![0, 1],
        },
    );
    let shares = split_by_mirror_group(&entry, |_| Ok(1)).expect("split");
    assert_eq!(shares.len(), 1);
    assert_eq!(shares[0].idempotency_key, entry.idempotency_key);
}
