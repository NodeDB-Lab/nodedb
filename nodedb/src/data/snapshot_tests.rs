use super::*;
use crate::types::replay_stamp::LsnRange;

#[test]
fn empty_snapshot_roundtrip() {
    let bytes = CoreSnapshot::empty().to_bytes().unwrap();
    let decoded = CoreSnapshot::from_bytes(&bytes).unwrap();
    assert_eq!(decoded, CoreSnapshot::empty());
    assert_eq!(decoded.replay_floor(), 0);
    assert_eq!(decoded.applied_high_lsn(), 0);
}

#[test]
fn snapshot_with_files_roundtrip() {
    let snap = CoreSnapshot {
        stamp: ReplayStamp {
            prefix: 40,
            applied_above: vec![LsnRange { start: 42, end: 45 }],
        },
        files: vec![
            SnapshotFile {
                component: SnapshotComponent::Sparse,
                path: "sparse/core-0.redb".into(),
                bytes: vec![1, 2, 3],
            },
            SnapshotFile {
                component: SnapshotComponent::Kv,
                path: "kv-ckpt/core-0/MANIFEST".into(),
                bytes: vec![4],
            },
        ],
        dirs: vec![SnapshotDir {
            component: SnapshotComponent::Kv,
            path: "kv-ckpt/core-0/gen-0".into(),
        }],
    };
    let decoded = CoreSnapshot::from_bytes(&snap.to_bytes().unwrap()).unwrap();
    assert_eq!(decoded, snap);
    assert_eq!(decoded.replay_floor(), 40);
    assert_eq!(decoded.applied_high_lsn(), 45);
    assert!(decoded.approx_size() > 0);
}

#[test]
fn garbage_is_a_decode_error() {
    assert!(CoreSnapshot::from_bytes(&[0xC1, 0xFF]).is_err());
    assert!(NodeSnapshot::from_bytes(&[0xC1, 0xFF]).is_err());
}
