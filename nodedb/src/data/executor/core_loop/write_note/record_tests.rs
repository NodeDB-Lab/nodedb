use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{QualifiedCollection, Surrogate};

use super::super::tests::{make_core, make_request, point_put, wal_task};
use super::*;
use crate::bridge::envelope::{PhysicalPlan, Status};
use crate::data::executor::handlers::kv::crud::KvWriteParams;

fn kv_put(core: &mut CoreLoop, lsn: u64) -> crate::bridge::envelope::Response {
    core.execute_kv_put(
        &wal_task(lsn),
        KvWriteParams {
            did: DatabaseId::DEFAULT.as_u64(),
            tid: 1,
            collection: "kv",
            key: b"k1".as_slice(),
            value: b"v1".as_slice(),
            ttl_ms: 0,
            surrogate: Surrogate::new(3),
            rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning: None,
            rls_filters: &[],
        },
    )
}

#[test]
fn a_write_advances_the_watermark_and_never_regresses_it() {
    let (mut core, _, _, _dir) = make_core();
    let resp = point_put(&mut core, &wal_task(10), "orders", "o1", 7, "1");
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(core.watermark, Lsn::new(10));

    point_put(&mut core, &wal_task(20), "orders", "o1", 7, "2");
    assert_eq!(core.watermark, Lsn::new(20));

    point_put(&mut core, &wal_task(15), "orders", "o1", 7, "3");
    assert_eq!(core.watermark, Lsn::new(20));
}

#[test]
fn a_kv_truncate_advances_the_watermark() {
    let (mut core, _, _, _dir) = make_core();
    assert_eq!(kv_put(&mut core, 42).status, Status::Ok);
    let resp = core.execute_kv_truncate(&wal_task(50), DatabaseId::DEFAULT.as_u64(), 1, "kv");
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(core.watermark, Lsn::new(50));
}

#[test]
fn an_autocommit_apply_is_named_by_the_next_replay_stamp() {
    let (mut core, _, _, _dir) = make_core();
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(40));
    assert_eq!(kv_put(&mut core, 42).status, Status::Ok);

    let stamp = core.floors.applied_prefix.stamp().expect("exact stamp");
    assert!(
        stamp.skips(42),
        "the applied write is in every later artifact"
    );
    assert!(
        !stamp.skips(41),
        "a record between the floor and the applied write still replays"
    );
}

#[test]
fn no_wal_lsn_notes_nothing() {
    let (mut core, _, _, _dir) = make_core();
    let task = ExecutionTask::new(make_request(PhysicalPlan::Document(DocumentOp::PointGet {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "x"),
        document_id: "y".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        include_version: false,
    })));

    point_put(&mut core, &task, "orders", "o1", 7, "1");
    assert_eq!(core.watermark, Lsn::ZERO);
}
