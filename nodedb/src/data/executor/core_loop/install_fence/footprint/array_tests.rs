use nodedb_physical::physical_plan::PhysicalPlan;
use nodedb_types::TenantId;

use super::super::keys::tests::{key, scope, write};
use super::super::plan::plan_footprint;
use super::*;
use crate::types::DatabaseId;

fn class(plan: PhysicalPlan) -> Footprint {
    plan_footprint(&plan, &scope())
}

fn array(name: &str) -> ArrayId {
    ArrayId::new(TenantId::new(1), name)
}

#[test]
fn an_array_put_keys_its_array() {
    let put = PhysicalPlan::Array(ArrayOp::Put {
        array_id: array("grid"),
        cells_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: None,
        vshard_id: 0,
    });
    assert_eq!(class(put), write(vec![key("grid")]));
}

#[test]
fn an_array_sync_frame_keys_its_array_and_its_stream() {
    let delete = PhysicalPlan::Array(ArrayOp::Delete {
        array_id: array("grid"),
        coords_msgpack: Vec::new(),
        wal_lsn: 0,
        provenance: Some(SyncProvenance {
            producer_id: 2,
            epoch: 1,
            stream_id: 3,
            seq: 1,
        }),
        vshard_id: 0,
    });
    assert_eq!(
        class(delete),
        write(vec![
            key("grid"),
            crate::data::executor::core_loop::install_fence::FenceKey::SyncStream {
                producer_id: 2,
                stream_id: 3,
            },
        ])
    );
}

#[test]
fn a_rekey_keys_both_arrays() {
    let rekey = PhysicalPlan::Array(ArrayOp::RekeyArray {
        array_id: array("old"),
        target: array("new"),
    });
    assert_eq!(class(rekey), write(vec![key("old"), key("new")]));
}

#[test]
fn an_array_of_another_database_keys_in_that_database() {
    let other = ArrayId::in_database(TenantId::new(1), DatabaseId::new(7), "arr");
    let drop = PhysicalPlan::Array(ArrayOp::DropArray { array_id: other });
    assert_eq!(
        class(drop),
        write(vec![
            crate::data::executor::core_loop::install_fence::FenceKey::Collection {
                db: DatabaseId::new(7),
                name: "7/arr".into(),
            }
        ])
    );
}

#[test]
fn a_cluster_flush_keys_its_array() {
    let flush = PhysicalPlan::ClusterArray(ClusterArrayOp::Flush {
        array_id: array("grid"),
        prefix_bits: 0,
    });
    assert_eq!(class(flush), write(vec![key("grid")]));
}
