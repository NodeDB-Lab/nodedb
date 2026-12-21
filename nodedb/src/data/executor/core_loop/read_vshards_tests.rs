use nodedb_physical::physical_plan::GraphOp;

use crate::bridge::envelope::PhysicalPlan;
use crate::data::executor::core_loop::tests::{make_core, make_request};
use crate::data::executor::task::ExecutionTask;
use crate::types::{Lsn, VShardId};

fn graph_stats() -> PhysicalPlan {
    PhysicalPlan::Graph(GraphOp::Stats {
        collection: None,
        as_of: None,
    })
}

/// A graph read on a core no write ever reached reports every vShard the
/// core hosts: the CSR partition it scanned holds all of them.
#[test]
fn a_graph_read_reports_every_hosted_vshard_with_no_write_recorded() {
    let (mut core, _, _, _dir) = make_core();
    core.set_num_cores(4);
    core.core_id = 1;
    let shards = core.read_vshards(&ExecutionTask::new(make_request(graph_stats())));
    let reported: Vec<u32> = shards.iter().map(VShardId::as_u32).collect();
    let hosted: Vec<u32> = (0..VShardId::COUNT).filter(|v| v % 4 == 1).collect();
    assert_eq!(reported, hosted);
}

/// A write scans nothing a read-set entry names.
#[test]
fn a_write_reports_no_vshard() {
    let (core, _, _, _dir) = make_core();
    let task = ExecutionTask::with_wal_lsn(make_request(graph_stats()), Some(Lsn::new(9)));
    assert!(core.read_vshards(&task).is_empty());
}
