use nodedb_array::types::ArrayId;
use nodedb_cluster::calvin::types::{EngineKeySet, SortedVec};
use nodedb_types::{DatabaseId, QualifiedCollection, TenantId};

use super::*;

/// Array cell writes enlist the vShards their tiles live on, one key set
/// per array. A flush is refused.
#[test]
fn array_cell_writes_lock_their_tile_vshards() {
    let array_id = ArrayId::new(TenantId::new(1), "grid");
    let mut keys = WriteKeys::default();
    for (vshard_id, delete) in [(40, false), (7, true), (40, true)] {
        let op = if delete {
            ArrayOp::Delete {
                array_id: array_id.clone(),
                coords_msgpack: Vec::new(),
                wal_lsn: 0,
                provenance: None,
                vshard_id,
            }
        } else {
            ArrayOp::Put {
                array_id: array_id.clone(),
                cells_msgpack: Vec::new(),
                wal_lsn: 0,
                provenance: None,
                vshard_id,
            }
        };
        add_array_keys(&mut keys, &op).expect("a cell write has keys");
    }
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "grid").to_string();
    assert_eq!(
        keys.into_key_sets(),
        vec![EngineKeySet::Array {
            collection,
            vshards: SortedVec::new(vec![7, 40, 40]),
        }]
    );

    let flush = ArrayOp::Flush {
        array_id,
        wal_lsn: 0,
    };
    assert!(add_array_keys(&mut WriteKeys::default(), &flush).is_err());
}
