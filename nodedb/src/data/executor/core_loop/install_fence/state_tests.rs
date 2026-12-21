use super::*;

fn collection(name: &str) -> FenceKey {
    FenceKey::Collection {
        db: DatabaseId::DEFAULT,
        name: name.into(),
    }
}

fn fence(keys: &[FenceKey]) -> InstallFence {
    InstallFence::new(keys.iter().cloned().collect())
}

fn write(keys: Vec<FenceKey>, vshard: u32) -> Footprint {
    Footprint::Write {
        keys,
        vshard: VShardId::new(vshard),
    }
}

fn whole(db: u64, vshard: u32) -> Footprint {
    Footprint::WholeDatabase {
        db: DatabaseId::new(db),
        vshard: VShardId::new(vshard),
    }
}

#[test]
fn a_read_of_another_collection_is_admitted() {
    let fence = fence(&[collection("a")]);
    assert!(fence.admits(&Footprint::Keys(vec![collection("b")])));
    assert!(!fence.admits(&Footprint::Keys(vec![collection("a")])));
}

#[test]
fn a_write_of_disjoint_keys_is_admitted() {
    let fence = fence(&[collection("a"), FenceKey::VShard(VShardId::new(0))]);
    assert!(fence.admits(&write(vec![collection("b")], 1)));
    assert!(!fence.admits(&write(vec![collection("a")], 1)));
    assert!(!fence.admits(&write(vec![collection("b"), collection("a")], 1)));
}

#[test]
fn a_waiting_write_holds_a_later_read_and_write_of_its_keys() {
    let mut fence = fence(&[collection("a")]);
    fence.blocked.add(&write(vec![collection("b")], 1));
    assert!(!fence.admits(&Footprint::Keys(vec![collection("b")])));
    assert!(!fence.admits(&write(vec![collection("b")], 2)));
    assert!(fence.admits(&Footprint::Keys(vec![collection("c")])));
}

#[test]
fn a_whole_database_task_waits_for_any_key_of_its_database() {
    let fence = fence(&[FenceKey::Graph {
        db: DatabaseId::DEFAULT,
        tenant: TenantId::new(1),
    }]);
    assert!(!fence.admits(&whole(0, 1)));
    assert!(fence.admits(&whole(7, 1)));
}

/// A sync stream spans databases: a frame of the stream into any
/// database waits, and a whole-database task of another database runs.
#[test]
fn a_fenced_sync_stream_holds_its_frames_in_every_database() {
    let stream = FenceKey::SyncStream {
        producer_id: 3,
        stream_id: 4,
    };
    let fence = fence(std::slice::from_ref(&stream));
    let other = FenceKey::Collection {
        db: DatabaseId::new(7),
        name: "7/x".into(),
    };
    assert!(!fence.admits(&write(vec![other.clone(), stream], 1)));
    assert!(fence.admits(&write(vec![other], 1)));
    assert!(fence.admits(&whole(0, 1)), "the stream names no database");
}

/// A waiting CRDT apply holds its tenant's CRDT state and its database.
#[test]
fn a_waiting_crdt_tenant_key_holds_its_database() {
    let tenant = FenceKey::CrdtTenant {
        db: DatabaseId::DEFAULT,
        tenant: TenantId::new(1),
    };
    let mut fence = fence(&[collection("a")]);
    fence
        .blocked
        .add(&write(vec![collection("a"), tenant.clone()], 1));
    assert!(!fence.admits(&write(vec![collection("c"), tenant], 2)));
    assert!(!fence.admits(&whole(0, 2)));
    assert!(fence.admits(&whole(7, 2)));
}

/// A transaction's overlay orders its own tasks alone.
#[test]
fn a_waiting_overlay_key_holds_its_transaction_alone() {
    let overlay = |txn: u64| FenceKey::TxnOverlay(TxnId::new(txn));
    let mut fence = fence(&[collection("a")]);
    fence
        .blocked
        .add(&Footprint::Keys(vec![collection("a"), overlay(7)]));
    assert!(!fence.admits(&Footprint::Keys(vec![overlay(7)])));
    assert!(fence.admits(&Footprint::Keys(vec![overlay(8)])));
}

#[test]
fn a_core_task_never_passes_an_armed_fence() {
    assert!(!fence(&[]).admits(&Footprint::Core));
}

/// A marker's install never passes an armed fence, even of disjoint
/// keys. While it waits it holds its keys and vShard, and no other
/// later task.
#[test]
fn a_waiting_marker_install_holds_its_keys_and_vshard_alone() {
    let mut fence = fence(&[collection("fill")]);
    let marker = Footprint::WriteAfterPark {
        keys: vec![collection("b")],
        vshard: VShardId::new(1),
    };
    assert!(!fence.admits(&marker), "a disjoint marker waits");
    fence.blocked.add(&marker);
    assert!(!fence.admits(&write(vec![collection("b")], 2)));
    assert!(!fence.admits(&write(vec![collection("c")], 1)));
    assert!(fence.admits(&write(vec![collection("c")], 2)));
    assert!(fence.admits(&Footprint::Keys(vec![collection("c")])));
}

#[test]
fn an_empty_footprint_passes_a_waiting_core_task() {
    let mut fence = fence(&[]);
    fence.blocked.add(&Footprint::Core);
    assert!(fence.admits(&Footprint::Keys(Vec::new())));
    assert!(!fence.admits(&Footprint::Keys(vec![collection("b")])));
    assert!(!fence.admits(&write(Vec::new(), 1)));
}

#[test]
fn waiting_background_work_holds_no_later_task() {
    let mut fence = fence(&[collection("a")]);
    assert!(
        !fence.admits(&Footprint::Background),
        "it waits for the install"
    );
    fence.blocked.add(&Footprint::Background);
    assert!(fence.admits(&whole(7, 1)));
    assert!(fence.admits(&Footprint::Keys(vec![collection("b")])));
}

#[test]
fn a_write_of_a_fenced_vshard_waits_in_any_database() {
    let mut fence = fence(&[FenceKey::VShard(VShardId::new(3))]);
    let other = |name: &str| FenceKey::Collection {
        db: DatabaseId::new(7),
        name: name.into(),
    };
    assert!(!fence.admits(&write(vec![other("x")], 3)));
    assert!(!fence.admits(&whole(7, 3)));
    assert!(fence.admits(&write(vec![other("x")], 4)));
    fence.blocked.add(&write(vec![other("y")], 4));
    assert!(
        !fence.admits(&write(vec![other("x")], 4)),
        "a waiting write holds its vShard"
    );
    assert!(!fence.admits(&whole(8, 4)));
}

#[test]
fn a_waiting_whole_database_task_holds_every_later_task_of_its_database() {
    let mut fence = fence(&[collection("a")]);
    fence.blocked.add(&whole(0, 1));
    assert!(!fence.admits(&Footprint::Keys(vec![collection("b")])));
    assert!(!fence.admits(&write(vec![collection("b")], 2)));
    assert!(!fence.admits(&whole(0, 2)));
    assert!(fence.admits(&whole(7, 2)));
}

#[test]
fn a_waiter_keeps_the_footprint_it_was_held_by() {
    let mut fence = fence(&[collection("a")]);
    let task = ExecutionTask::new(crate::data::executor::core_loop::tests::make_request(
        crate::bridge::envelope::PhysicalPlan::Meta(
            nodedb_physical::physical_plan::MetaOp::Compact,
        ),
    ));
    let request_id = task.request_id();
    fence.hold(task, write(vec![collection("b")], 1));
    fence.recompute_blocked();
    assert!(
        !fence.admits(&Footprint::Keys(vec![collection("b")])),
        "the stored footprint holds the key, not the plan's"
    );
    assert!(fence.remove_waiter(request_id));
    assert!(fence.admits(&Footprint::Keys(vec![collection("b")])));
}

/// Connection `id` accepted by node `origin_node`.
fn connection_of(origin_node: u64, id: u64) -> ClientStream {
    ClientStream {
        origin_node,
        id: crate::control::server::shared::session::ConnectionId::new(id).expect("non-zero id"),
    }
}

/// Connection `id` accepted by this test's local node.
fn connection(id: u64) -> ClientStream {
    connection_of(1, id)
}

/// A task of `connection` on `vshard`, or internal work with `None`.
fn task_on(connection_id: Option<u64>, vshard: u32) -> ExecutionTask {
    use crate::bridge::envelope::RequestStream;
    let stream = connection_id.map_or(RequestStream::Internal, |id| {
        RequestStream::Connection(connection(id))
    });
    task_on_stream(stream, vshard)
}

/// A task of `stream` on `vshard`.
fn task_on_stream(stream: crate::bridge::envelope::RequestStream, vshard: u32) -> ExecutionTask {
    ExecutionTask::new(Request {
        stream,
        vshard_id: VShardId::new(vshard),
        ..crate::data::executor::core_loop::tests::make_request(
            crate::bridge::envelope::PhysicalPlan::Meta(
                nodedb_physical::physical_plan::MetaOp::Compact,
            ),
        )
    })
}

fn stream(connection_id: u64, vshard: u32) -> Option<StreamKey> {
    Some((connection(connection_id), VShardId::new(vshard)))
}

fn read(name: &str) -> Footprint {
    Footprint::Keys(vec![collection(name)])
}

/// Two nodes' connections with one id are distinct streams. A waiter
/// forwarded from one node holds no task of the other node's client.
#[test]
fn equal_connection_ids_of_two_origin_nodes_are_distinct_streams() {
    use crate::bridge::envelope::RequestStream;
    let first = connection_of(1, 7);
    let second = connection_of(2, 7);
    assert_ne!(first, second);
    let mut fence = fence(&[]);
    fence.hold(
        task_on_stream(RequestStream::Connection(first), 0),
        Footprint::Ordered,
    );
    let on = |client: ClientStream| Some((client, VShardId::new(0)));
    assert!(!fence.admits_task(&read("b"), on(first)));
    assert!(fence.admits_task(&read("b"), on(second)));
    assert!(fence.admits_task(&write(vec![collection("b")], 0), on(second)));
}

/// A waiting client list holds its own connection's later task on its
/// vShard. Another connection's task and another vShard's task run.
#[test]
fn a_waiting_client_list_holds_its_own_stream_alone() {
    let mut fence = fence(&[]);
    assert!(!fence.admits_task(&Footprint::Ordered, stream(1, 0)));
    fence.hold(task_on(Some(1), 0), Footprint::Ordered);
    assert!(!fence.admits_task(&read("b"), stream(1, 0)));
    assert!(!fence.admits_task(&write(vec![collection("b")], 0), stream(1, 0)));
    assert!(fence.admits_task(&read("b"), stream(2, 0)));
    assert!(fence.admits_task(&write(vec![collection("b")], 0), stream(2, 0)));
    assert!(fence.admits_task(&read("b"), stream(1, 1)));
}

/// A waiting ordered read holds every later internal task, which no
/// connection orders.
#[test]
fn a_waiting_ordered_read_holds_later_internal_tasks() {
    let mut fence = fence(&[]);
    fence.hold(task_on(Some(1), 0), Footprint::Ordered);
    assert!(!fence.admits_task(&read("b"), None));
    assert!(!fence.admits_task(&whole(7, 1), None));
}

/// An internal unkeyed read is a core task: it holds every later task
/// of every stream.
#[test]
fn a_waiting_internal_meta_read_holds_every_later_task() {
    let mut fence = fence(&[]);
    fence.hold(task_on(None, 0), Footprint::Core);
    assert!(!fence.admits_task(&read("b"), stream(2, 0)));
    assert!(!fence.admits_task(&read("b"), stream(1, 3)));
    assert!(!fence.admits_task(&read("b"), None));
}

/// A read and a later write pipelined on one connection and vShard keep
/// their order, though the write touches no key the read holds.
#[test]
fn a_read_and_a_write_pipelined_on_one_stream_keep_their_order() {
    let mut fence = fence(&[collection("a")]);
    fence.hold(task_on(Some(1), 0), read("a"));
    let later_write = write(vec![collection("b")], 0);
    assert!(fence.admits(&later_write), "the footprints are disjoint");
    assert!(!fence.admits_task(&later_write, stream(1, 0)));
    assert!(fence.admits_task(&later_write, stream(2, 0)));
    assert!(fence.admits_task(&later_write, None));
}

/// A cancel touches no fenced state: it reaches a waiter of its own
/// stream.
#[test]
fn an_empty_footprint_passes_a_waiter_of_its_stream() {
    let mut fence = fence(&[]);
    fence.hold(task_on(Some(1), 0), Footprint::Ordered);
    assert!(fence.admits_task(&Footprint::Keys(Vec::new()), stream(1, 0)));
    assert!(fence.admits_task(&Footprint::Keys(Vec::new()), None));
}

/// A removed waiter no longer holds its stream.
#[test]
fn a_removed_waiter_frees_its_stream() {
    let mut fence = fence(&[]);
    let task = task_on(Some(1), 0);
    let request_id = task.request_id();
    fence.hold(task, Footprint::Ordered);
    assert!(fence.remove_waiter(request_id));
    assert!(fence.admits_task(&read("b"), stream(1, 0)));
    assert!(fence.admits_task(&read("b"), None));
}
