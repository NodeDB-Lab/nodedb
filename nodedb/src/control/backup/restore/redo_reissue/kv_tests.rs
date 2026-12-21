use super::*;
use crate::engine::kv::hash_table::{KvSnapshotKeyHistory, KvSnapshotRow, KvSnapshotVersion};

fn table() -> KvSnapshotTable {
    KvSnapshotTable {
        rows: vec![KvSnapshotRow {
            key: b"a".to_vec(),
            value: b"a2".to_vec(),
            expire_at_ms: 0,
            surrogate: 3,
            sys_from: 20,
        }],
        history: vec![
            KvSnapshotKeyHistory {
                key: b"a".to_vec(),
                versions: vec![KvSnapshotVersion {
                    sys_from: 10,
                    sys_to: 20,
                    value: b"a1".to_vec(),
                    expire_at_ms: 0,
                    surrogate: 3,
                }],
            },
            KvSnapshotKeyHistory {
                key: b"gone".to_vec(),
                versions: vec![KvSnapshotVersion {
                    sys_from: 5,
                    sys_to: 8,
                    value: b"g".to_vec(),
                    expire_at_ms: 0,
                    surrogate: 4,
                }],
            },
        ],
    }
}

/// Every key keeps its live row and its ended versions with their
/// ordinals. A key that ends deleted keeps its history.
#[test]
fn every_version_keeps_its_ordinal() {
    let keys = key_versions(table());
    assert_eq!(keys.len(), 2);
    let a = &keys[b"a".as_slice()];
    assert_eq!(a.live.as_ref().map(|l| l.sys_from), Some(20));
    assert_eq!(
        a.history
            .iter()
            .map(|v| (v.sys_from, v.sys_to))
            .collect::<Vec<_>>(),
        vec![(10, 20)]
    );
    let gone = &keys[b"gone".as_slice()];
    assert!(gone.live.is_none());
    assert_eq!(gone.history[0].sys_from, 5);
}

/// A key's unit carries one `kv_restore` sub-record under the
/// destination surrogate and locks the key.
#[test]
fn a_key_unit_carries_every_version() {
    let target = DatabaseTarget {
        source: crate::types::DatabaseId::DEFAULT,
        dest: crate::types::DatabaseId::DEFAULT,
        restore_id: 1,
        restore_cut: i64::MAX,
        event_source: crate::event::EventSource::Restore,
    };
    let name = target.bare("sessions");
    let mut keys = key_versions(table());
    let versions = keys.remove(b"a".as_slice()).expect("key a");
    let unit = key_unit(
        &name,
        b"a".to_vec(),
        versions,
        nodedb_types::Surrogate::new(9),
    )
    .expect("unit");
    assert_eq!(unit.ops.len(), 1);
    let redo = KvRestoreRedo::decode(&unit.ops[0].payload).expect("kv_restore");
    assert_eq!(redo.surrogate, 9);
    assert_eq!(redo.live.map(|l| l.sys_from), Some(20));
    assert_eq!(redo.history.len(), 1);
    assert_eq!(unit.kv_keys[0].key, b"a");
    assert_eq!(
        unit.identities[0].surrogate,
        nodedb_types::Surrogate::new(9)
    );
}
