use nodedb_array::types::cell_value::value::CellValue;
use nodedb_array::types::coord::value::CoordValue;
use nodedb_types::{Surrogate, TenantId};

use super::*;
use crate::engine::array::wal::{ArrayPutPayload, encode_put_with_version};

fn sample() -> ArrayRestoreRedo {
    ArrayRestoreRedo {
        array_id: ArrayId::new(TenantId::new(1), "grid"),
        vshard_id: 12,
        puts: vec![ArrayPutCell {
            coord: vec![CoordValue::Int64(1)],
            attrs: vec![CellValue::Int64(7)],
            surrogate: Surrogate::new(3),
            system_from_ms: 100,
            valid_from_ms: 0,
            valid_until_ms: i64::MAX,
        }],
        deletes: vec![ArrayDeleteCell {
            coord: vec![CoordValue::Int64(2)],
            system_from_ms: 200,
            erasure: false,
        }],
    }
}

#[test]
fn a_restored_array_round_trips() {
    let bytes = sample().encode().expect("encode");
    assert_eq!(ArrayRestoreRedo::decode(&bytes), Some(sample()));
}

#[test]
fn a_plain_array_put_is_no_restored_array() {
    let restored = sample();
    let put = encode_put_with_version(&ArrayPutPayload {
        array_id: restored.array_id,
        vshard_id: restored.vshard_id,
        cells: restored.puts,
        provenance: None,
    })
    .expect("encode");
    assert!(ArrayRestoreRedo::decode(&put).is_none());
}
