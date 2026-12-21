use super::*;
use crate::types::TenantId;
use nodedb_array::types::ArrayId;

fn array_id() -> ArrayId {
    ArrayId::new(TenantId::new(1), "g")
}

#[test]
fn put_carries_the_minted_lsn() {
    let mut plan = PhysicalPlan::Array(ArrayOp::Put {
        array_id: array_id(),
        cells_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    stamp_minted_lsn(&mut plan, Lsn::new(77));
    let PhysicalPlan::Array(ArrayOp::Put { wal_lsn, .. }) = plan else {
        panic!("expected an array put");
    };
    assert_eq!(wal_lsn, 77);
}

#[test]
fn delete_carries_the_minted_lsn() {
    let mut plan = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: array_id(),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    stamp_minted_lsn(&mut plan, Lsn::new(9));
    let PhysicalPlan::Array(ArrayOp::Delete { wal_lsn, .. }) = plan else {
        panic!("expected an array delete");
    };
    assert_eq!(wal_lsn, 9);
}

#[test]
fn flush_watermark_is_left_alone() {
    let mut plan = PhysicalPlan::Array(ArrayOp::Flush {
        array_id: array_id(),
        wal_lsn: 5,
    });
    stamp_minted_lsn(&mut plan, Lsn::new(100));
    let PhysicalPlan::Array(ArrayOp::Flush { wal_lsn, .. }) = plan else {
        panic!("expected an array flush");
    };
    assert_eq!(wal_lsn, 5);
}
