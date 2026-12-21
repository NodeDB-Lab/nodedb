use std::sync::Arc;

use nodedb_wal::WalRecord;
use nodedb_wal::WalRecordArgs;
use nodedb_wal::record::RecordType;

use super::CoreLoop;
use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::wal_dispatch::wal_append_if_write;
use crate::types::{DatabaseId, TenantId, VShardId};
use crate::wal::manager::WalManager;
use nodedb_physical::physical_plan::GraphOp;

const TID: u64 = 7;

struct CoreHarness {
    core: CoreLoop,
    _req_tx: nodedb_bridge::buffer::Producer<crate::bridge::dispatch::BridgeRequest>,
    _resp_rx: nodedb_bridge::buffer::Consumer<crate::bridge::dispatch::BridgeResponse>,
    _dir: tempfile::TempDir,
}

fn make_core() -> CoreHarness {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let dir = tempfile::tempdir().expect("tempdir");
    let (req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    let core = CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir.path(),
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core");
    CoreHarness {
        core,
        _req_tx: req_tx,
        _resp_rx: resp_rx,
        _dir: dir,
    }
}

fn has_label(core: &CoreLoop, node_id: &str, label: &str) -> bool {
    let Some(partition) = core.csr_partition(DatabaseId::DEFAULT.as_u64(), TID) else {
        return false;
    };
    let Some(id) = partition.node_id(node_id) else {
        return false;
    };
    partition.node_has_label(id.raw(partition.partition_tag()), label)
}

#[test]
fn autocommit_set_node_labels_produces_durable_lsn() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let plan = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "alice".to_string(),
        labels: vec!["Person".to_string()],
    });
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append set node labels");
    assert!(
        outcome.lsn.is_some(),
        "autocommit GraphOp::SetNodeLabels must be durably WAL-appended \
         (pre-fix: it fell through the catch-all and was never logged)"
    );
}

#[test]
fn autocommit_remove_node_labels_produces_durable_lsn() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let plan = PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
        node_id: "alice".to_string(),
        labels: vec!["Person".to_string()],
    });
    let outcome = wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append remove node labels");
    assert!(
        outcome.lsn.is_some(),
        "autocommit GraphOp::RemoveNodeLabels must be durably WAL-appended \
         (pre-fix: it fell through the catch-all and was never logged)"
    );
}

#[test]
fn replay_from_empty_sets_label_on_existing_node() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let plan = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "alice".to_string(),
        labels: vec!["Person".to_string()],
    });
    wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    // The node already exists in the CSR here (as it would after the
    // redb-backed edge rebuild for a node that also has edges); replay
    // still applies the label unconditionally regardless of prior
    // existence.
    h.core
        .csr_partition_mut(DatabaseId::DEFAULT.as_u64(), TID)
        .add_node("alice")
        .expect("seed node");

    h.core.replay_graph_node_label_wal(&records, 1);

    assert!(
        has_label(&h.core, "alice", "Person"),
        "label must be present after replay from empty \
         (pre-fix: SetNodeLabels was never WAL-logged, so nothing to replay)"
    );
}

#[test]
fn remove_after_set_leaves_label_absent_after_replay() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let set_plan = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "alice".to_string(),
        labels: vec!["Person".to_string()],
    });
    let remove_plan = PhysicalPlan::Graph(GraphOp::RemoveNodeLabels {
        node_id: "alice".to_string(),
        labels: vec!["Person".to_string()],
    });
    for plan in [&set_plan, &remove_plan] {
        wal_append_if_write(
            &wal,
            TenantId::new(TID),
            VShardId::new(0),
            DatabaseId::DEFAULT,
            plan,
        )
        .expect("wal append");
    }
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    // Seeding is incidental here (this test is about Set-then-Remove
    // ordering, not vivification) — replay would create "alice" from the
    // Set record regardless of whether it is pre-seeded.
    h.core
        .csr_partition_mut(DatabaseId::DEFAULT.as_u64(), TID)
        .add_node("alice")
        .expect("seed node");

    h.core.replay_graph_node_label_wal(&records, 1);

    assert!(
        !has_label(&h.core, "alice", "Person"),
        "label must be absent after Set-then-Remove replay \
         (proves ordering and that Remove is logged too)"
    );
}

#[test]
fn label_on_edgeless_node_survives_replay() {
    let dir = tempfile::tempdir().expect("wal tempdir");
    let wal = WalManager::open_for_testing(&dir.path().join("wal")).expect("open wal");
    let plan = PhysicalPlan::Graph(GraphOp::SetNodeLabels {
        node_id: "ghost".to_string(),
        labels: vec!["Person".to_string()],
    });
    wal_append_if_write(
        &wal,
        TenantId::new(TID),
        VShardId::new(0),
        DatabaseId::DEFAULT,
        &plan,
    )
    .expect("wal append");
    wal.sync().expect("wal sync");
    let records = wal.replay().expect("wal replay read");

    let mut h = make_core();
    // No node seeded — "ghost" never had an edge, so the redb-backed CSR
    // rebuild never created it. The live `SetNodeLabels` handler still
    // vivifies a never-edged node via `ensure_node` (this WAL record only
    // exists because that live call already succeeded), so replay must
    // reproduce the same vivification rather than drop the label.
    h.core.replay_graph_node_label_wal(&records, 1);

    let partition = h.core.csr_partition(DatabaseId::DEFAULT.as_u64(), TID);
    assert!(
        partition.is_some_and(|p| p.contains_node("ghost")),
        "replaying a label on a never-edged node must vivify the node, \
         matching the live handler"
    );
    assert!(
        has_label(&h.core, "ghost", "Person"),
        "the label itself must be set after replay, not just the node created"
    );
}

#[test]
fn malformed_payload_does_not_panic() {
    let record = WalRecord::new(WalRecordArgs {
        record_type: RecordType::GraphNodeLabelSet as u32,
        lsn: 1,
        tenant_id: TID,
        vshard_id: 0,
        database_id: 0,
        payload: vec![0xff, 0xff, 0xff],
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");

    let mut h = make_core();
    h.core
        .replay_graph_node_label_wal(std::slice::from_ref(&record), 1);
    // No panic is the assertion.
}

fn open_core_at(dir: &std::path::Path) -> CoreLoop {
    use crate::bridge::dispatch::{BridgeRequest, BridgeResponse};
    use nodedb_bridge::buffer::RingBuffer;

    let (_req_tx, req_rx) = RingBuffer::channel::<BridgeRequest>(64);
    let (resp_tx, _resp_rx) = RingBuffer::channel::<BridgeResponse>(64);
    CoreLoop::open(
        crate::data::executor::core_loop::CoreOpenParams::unencrypted(
            0,
            req_rx,
            resp_tx,
            dir,
            Arc::new(nodedb_types::OrdinalClock::new()),
            crate::data::executor::core_loop::test_governor(),
        ),
    )
    .expect("open core")
}

/// A committed redo record at `lsn` with one label set per `(node,
/// label)`, each without an ordinal: each version takes the applying
/// core's clock, so a version written twice shows as two versions.
fn label_redo(lsn: u64, sets: &[(&str, &str)]) -> WalRecord {
    let ops = sets
        .iter()
        .map(|(node, label)| crate::wal::RedoSubRecord {
            record_type: RecordType::GraphNodeLabelSet as u32,
            payload: crate::wal::NodeLabelRedo::live(node, &[label.to_string()])
                .encode()
                .expect("encode label op"),
        })
        .collect();
    let redo = crate::wal::RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn,
        tenant_id: TID,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: redo.to_bytes().expect("encode redo"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

fn version_count(core: &CoreLoop) -> usize {
    core.edge_store
        .scan_node_label_versions(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("scan label versions")
        .len()
}

fn replay(core: &mut CoreLoop, record: &WalRecord) {
    core.replay_transaction_redo_wal(
        std::slice::from_ref(record),
        1,
        &nodedb_wal::TombstoneSet::new(),
    )
    .expect("redo replay");
}

/// The store's mark is behind a redo record carrying two label ops. Replay
/// writes both versions, once each. A restart replays the record again
/// and writes neither a second time: both versions committed with the
/// record's mark.
#[test]
fn every_version_of_a_redo_record_lands_exactly_once() {
    let dir = tempfile::tempdir().expect("tempdir");
    {
        let core = open_core_at(dir.path());
        // An earlier record's version leaves the mark at 10.
        core.edge_store
            .put_node_label_version(
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                "carol",
                1,
                Some(10),
                &["City".to_string()],
            )
            .expect("seed an earlier version");
    }
    let record = label_redo(50, &[("alice", "Person"), ("bob", "Robot")]);
    {
        let mut core = open_core_at(dir.path());
        replay(&mut core, &record);
        assert_eq!(version_count(&core), 3, "both versions of the record land");
        assert!(has_label(&core, "alice", "Person"));
        assert!(has_label(&core, "bob", "Robot"));
    }
    let mut core = open_core_at(dir.path());
    replay(&mut core, &record);
    assert_eq!(
        version_count(&core),
        3,
        "a record whose mark landed writes no version again"
    );
    assert!(has_label(&core, "alice", "Person"));
    assert!(has_label(&core, "bob", "Robot"));
}

/// A redo label op that carries its ordinal writes its version at that
/// ordinal, whatever the applying core's clock reads.
#[test]
fn a_carried_ordinal_is_the_versions_ordinal() {
    let mut h = make_core();
    let op = crate::wal::NodeLabelRedo {
        node_id: "alice".into(),
        labels: vec!["Person".into()],
        system_from: Some(7_000),
        exact: false,
    };
    let record = WalRecord::new(WalRecordArgs {
        record_type: RecordType::GraphNodeLabelSet as u32,
        lsn: 3,
        tenant_id: TID,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: op.encode().expect("encode"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record");
    h.core
        .replay_graph_node_label_wal(std::slice::from_ref(&record), 1);
    assert_eq!(
        h.core
            .edge_store
            .scan_node_label_versions(DatabaseId::DEFAULT, TenantId::new(TID))
            .expect("scan"),
        vec![("alice".to_string(), 7_000, vec!["Person".to_string()])]
    );
}

/// An exact set replaces the node's labels and writes exactly its labels.
/// A newer stored version keeps the CSR at that version's labels.
#[test]
fn an_exact_set_restores_a_version_and_respects_a_newer_one() {
    let mut h = make_core();
    h.core
        .csr_partition_mut(DatabaseId::DEFAULT.as_u64(), TID)
        .add_node_label("alice", "Stale")
        .expect("seed label");
    let exact = |ordinal: i64, labels: &[&str]| crate::wal::NodeLabelRedo {
        node_id: "alice".into(),
        labels: labels.iter().map(|l| l.to_string()).collect(),
        system_from: Some(ordinal),
        exact: true,
    };
    let db = DatabaseId::DEFAULT.as_u64();
    let set = super::LabelOpKind::Set;
    let applied = h
        .core
        .apply_label_op(db, TID, &exact(500, &["Admin"][..]), set, None)
        .expect("exact set at 500");
    let version = applied.version.expect("a version");
    assert_eq!(version.labels, vec!["Admin".to_string()]);
    h.core
        .edge_store
        .put_node_label_versions(&[version], None)
        .expect("write version");
    assert!(has_label(&h.core, "alice", "Admin"));
    assert!(!has_label(&h.core, "alice", "Stale"));

    // An older restored version: history gains it, the CSR keeps the
    // newer version's labels.
    let applied = h
        .core
        .apply_label_op(db, TID, &exact(100, &["Person"][..]), set, None)
        .expect("exact set at 100");
    assert_eq!(
        applied.version.map(|v| v.labels),
        Some(vec!["Person".to_string()])
    );
    assert!(has_label(&h.core, "alice", "Admin"));
    assert!(!has_label(&h.core, "alice", "Person"));
}

/// A committed redo record at `lsn` with one label set per `(node,
/// label, ordinal)`. Each version carries its ordinal, so a version
/// written twice lands on one key.
fn label_redo_at(lsn: u64, sets: &[(&str, &str, i64)]) -> WalRecord {
    let ops = sets
        .iter()
        .map(|(node, label, ordinal)| crate::wal::RedoSubRecord {
            record_type: RecordType::GraphNodeLabelSet as u32,
            payload: crate::wal::NodeLabelRedo {
                node_id: (*node).into(),
                labels: vec![(*label).into()],
                system_from: Some(*ordinal),
                exact: false,
            }
            .encode()
            .expect("encode label op"),
        })
        .collect();
    let redo = crate::wal::RedoRecord {
        version: 1,
        ops,
        calvin_stamp: None,
        cross_shard_applied: None,
        row_sources: Vec::new(),
        publishes: Vec::new(),
        row_changes: Vec::new(),
        user_roles: Vec::new(),
        sum_targets: Vec::new(),
        pins: Default::default(),
    };
    WalRecord::new(WalRecordArgs {
        record_type: RecordType::TransactionRedo as u32,
        lsn,
        tenant_id: TID,
        vshard_id: 0,
        database_id: DatabaseId::DEFAULT.as_u64(),
        payload: redo.to_bytes().expect("encode redo"),
        encryption_key: None,
        preamble_bytes: None,
    })
    .expect("wal record")
}

/// An install's label rollback lowers the store's mark below the mark of
/// a record that committed after the install. Restart replay then
/// replays both records in LSN order. The later record writes its
/// versions again at the same `(node, ordinal)` keys, so no version
/// duplicates, and the rolled-back install's labels return.
#[test]
fn a_label_rollback_below_a_later_mark_replays_idempotently() {
    let dir = tempfile::tempdir().expect("tempdir");
    let install = label_redo_at(50, &[("alice", "Person", 5_000)]);
    let later = label_redo_at(60, &[("bob", "Robot", 6_000)]);
    {
        let mut core = open_core_at(dir.path());
        core.edge_store
            .put_node_label_version(
                DatabaseId::DEFAULT,
                TenantId::new(TID),
                "carol",
                1,
                Some(10),
                &["City".to_string()],
            )
            .expect("seed an earlier version");
        // The record after the install commits with its mark at 60.
        replay(&mut core, &later);
        assert_eq!(version_count(&core), 2);
        // The install's rollback lowers the mark to the one its first
        // version commit found, below the later record's mark.
        core.edge_store
            .lower_label_lsn_mark(10)
            .expect("lower the mark");
    }
    for restart in 0..2 {
        let mut core = open_core_at(dir.path());
        // Restart 0 finds the lowered mark. Restart 1 finds the mark
        // restart 0's replay raised, so the rollback lowers it again:
        // both restarts re-version the records.
        core.edge_store
            .lower_label_lsn_mark(10)
            .expect("lower the mark");
        core.replay_transaction_redo_wal(
            &[install.clone(), later.clone()],
            1,
            &nodedb_wal::TombstoneSet::new(),
        )
        .expect("redo replay");
        assert_eq!(
            version_count(&core),
            3,
            "restart {restart}: no version of the later record duplicates"
        );
        assert!(has_label(&core, "alice", "Person"));
        assert!(has_label(&core, "bob", "Robot"));
    }
}
