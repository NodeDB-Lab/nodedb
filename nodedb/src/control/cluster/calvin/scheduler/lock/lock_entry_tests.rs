use super::*;

const ALL: [LockMode; 4] = [
    LockMode::IntentShared,
    LockMode::Intent,
    LockMode::Shared,
    LockMode::Exclusive,
];

#[test]
fn compatibility_matrix() {
    assert!(LockMode::Intent.compatible(LockMode::Intent));
    assert!(LockMode::Shared.compatible(LockMode::Shared));
    assert!(!LockMode::Intent.compatible(LockMode::Shared));
    assert!(!LockMode::Shared.compatible(LockMode::Intent));
    for mode in ALL {
        assert!(!mode.compatible(LockMode::Exclusive));
        assert!(!LockMode::Exclusive.compatible(mode));
        assert_eq!(
            mode.compatible(LockMode::IntentShared),
            mode != LockMode::Exclusive
        );
        assert_eq!(
            LockMode::IntentShared.compatible(mode),
            mode != LockMode::Exclusive
        );
    }
}

#[test]
fn intent_shared_merges_to_the_mode_that_covers_it() {
    for mode in ALL {
        assert_eq!(LockMode::IntentShared.merge(mode), mode);
        assert_eq!(mode.merge(LockMode::IntentShared), mode);
    }
}

#[test]
fn the_group_mode_drops_when_the_strongest_holder_leaves() {
    let (reader, writer) = (TxnId::new(1, 0), TxnId::new(1, 1));
    let mut entry = LockEntry {
        mode: LockMode::IntentShared,
        holders: SmallVec::from_slice(&[(reader, LockMode::IntentShared)]),
        waiters: VecDeque::new(),
    };
    entry.hold(writer, LockMode::Intent);
    assert_eq!(entry.mode, LockMode::Intent);
    assert!(!entry.mode.compatible(LockMode::Shared));
    entry.drop_holder(writer);
    assert_eq!(entry.mode, LockMode::IntentShared);
    assert!(entry.mode.compatible(LockMode::Shared));
    assert_eq!(entry.holder_ids(), vec![reader]);
}

#[test]
fn merge_keeps_the_strongest_mode() {
    for mode in ALL {
        assert_eq!(mode.merge(mode), mode);
        assert_eq!(mode.merge(LockMode::Exclusive), LockMode::Exclusive);
        assert_eq!(LockMode::Exclusive.merge(mode), LockMode::Exclusive);
    }
    assert_eq!(
        LockMode::Shared.merge(LockMode::Intent),
        LockMode::Exclusive
    );
    assert_eq!(
        LockMode::Intent.merge(LockMode::Shared),
        LockMode::Exclusive
    );
}
