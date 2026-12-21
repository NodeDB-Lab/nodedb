use super::*;
use crate::engine::array::wal::ArrayPutCell;
use crate::wal::manager::WalManager;
use nodedb_array::types::ArrayId;
use nodedb_physical::physical_plan::PhysicalPlan;

fn open_wal(dir: &std::path::Path) -> WalManager {
    WalManager::open_for_testing(&dir.join("test.wal")).expect("open wal")
}

fn has_record_of_type(wal: &WalManager, record_type: nodedb_wal::record::RecordType) -> bool {
    wal.sync().expect("sync wal");
    wal.replay().expect("read wal").into_iter().any(|r| {
        nodedb_wal::record::RecordType::from_raw(r.logical_record_type()) == Some(record_type)
    })
}

#[test]
fn put_appends_array_put_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    // Empty cell batch is a valid encoding; the record shape is what matters.
    let cells: Vec<ArrayPutCell> = Vec::new();
    let plan = PhysicalPlan::Array(ArrayOp::Put {
        array_id: ArrayId::new(TenantId::new(1), "g"),
        cells_msgpack: zerompk::to_msgpack_vec(&cells).expect("encode cells"),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_some(), "Put must produce a durable LSN");
    assert!(has_record_of_type(
        &wal,
        nodedb_wal::record::RecordType::ArrayPut
    ));
}

#[test]
fn compact_appends_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = open_wal(dir.path());
    let plan = PhysicalPlan::Array(ArrayOp::Compact {
        array_id: ArrayId::new(TenantId::new(1), "g"),
        audit_retain_ms: None,
    });

    let outcome = super::super::wal_append_if_write(
        &wal,
        TenantId::new(1),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("append");
    assert!(outcome.lsn.is_none(), "Compact must produce no durable LSN");
}
