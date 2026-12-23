use super::*;
use nodedb_physical::physical_plan::{DocumentOp, KvOp, MetaOp};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn kv_put() -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

/// A KV write mints its record in the funnel, so it must be held to the
/// barrier: this is the arm that turns a lost acknowledged write loud.
#[test]
fn kv_write_requires_a_funnel_minted_redo() {
    assert_eq!(funnel_minted_redo_engine(&kv_put()), Some("kv"));
}

/// A committed transaction's redo apply mints its record in the funnel,
/// so an acknowledgement without it must trip the barrier.
#[test]
fn committed_redo_apply_requires_a_funnel_minted_redo() {
    let plan = PhysicalPlan::Meta(MetaOp::ApplyTransactionRedo {
        redo: vec![1],
        collections: vec!["c".into()],
        sum_targets: Vec::new(),
        origin: nodedb_physical::physical_plan::RedoOrigin::Commit,
        reads: Vec::new(),
        snapshot_ordinal: None,
        calvin: None,
        pins: Default::default(),
    });
    assert_eq!(funnel_minted_redo_engine(&plan), Some("transaction"));
}

/// A resolved write with no mutation appends no record, so its
/// acknowledgement waits on nothing. A predicate write that matched no
/// row resolves to it.
#[test]
fn an_empty_kv_resolved_write_is_not_held_to_the_barrier() {
    let empty = PhysicalPlan::Kv(KvOp::ResolvedWrite {
        mutations: Vec::new(),
        response_payload: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
    });
    assert_eq!(funnel_minted_redo_engine(&empty), None);
}

/// A read carries no durability obligation at all.
#[test]
fn read_requires_no_redo() {
    let plan = PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        field: "f".into(),
    });
    assert_eq!(funnel_minted_redo_engine(&plan), None);
}

/// The false-positive guard that decides whether this check is usable at
/// all: a document write that stores no row journals nothing and
/// legitimately reaches the barrier with no LSN.
#[test]
fn document_write_is_not_held_to_the_barrier() {
    let plan = PhysicalPlan::Document(DocumentOp::Truncate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    });
    assert!(plan_is_write(&plan));
    assert_eq!(funnel_minted_redo_engine(&plan), None);
}

/// Staged in-transaction writes are durable via the COMMIT redo funnel,
/// never via this dispatch — `plan_is_write` already excludes them.
#[test]
fn staged_transaction_write_is_not_held_to_the_barrier() {
    let plan = PhysicalPlan::Meta(MetaOp::StageWrite {
        plan: Box::new(kv_put()),
        check_facts: Vec::new(),
    });
    assert_eq!(funnel_minted_redo_engine(&plan), None);
}

/// The read route refuses a KV write before it is enqueued, and passes a
/// read and a staged write.
#[test]
fn the_read_route_refuses_a_write_it_cannot_log() {
    assert!(refuse_unlogged_write(&kv_put()).is_err());
    let staged = PhysicalPlan::Meta(MetaOp::StageWrite {
        plan: Box::new(kv_put()),
        check_facts: Vec::new(),
    });
    assert!(refuse_unlogged_write(&staged).is_ok());
    let read = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        key: b"k".to_vec(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(refuse_unlogged_write(&read).is_ok());
}

/// A zero-edge batch appends nothing on purpose, so it must not be held to
/// an invariant its non-empty sibling satisfies.
#[test]
fn empty_edge_batch_is_exempt() {
    let empty = PhysicalPlan::Graph(GraphOp::EdgePutBatch { edges: Vec::new() });
    assert_eq!(funnel_minted_redo_engine(&empty), None);

    let empty_delete = PhysicalPlan::Graph(GraphOp::EdgeDeleteBatch { edges: Vec::new() });
    assert_eq!(funnel_minted_redo_engine(&empty_delete), None);
}

/// The guard BITES: an engine whose writes the funnel must make durable
/// reached the acknowledgement with nothing to fsync.
#[test]
#[should_panic(expected = "no durable redo")]
fn missing_redo_trips_the_barrier() {
    assert_durable_before_ack(funnel_minted_redo_engine(&kv_put()));
}

/// A legitimately record-less plan passes the barrier silently — the case
/// that runs on every read and every document write.
#[test]
fn legitimately_record_less_plan_does_not_trip() {
    let before = writes_acked_without_durability();
    assert_durable_before_ack(None);
    assert_eq!(writes_acked_without_durability(), before);
}
