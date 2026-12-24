use super::*;
use crate::bridge::envelope::Status;
use crate::event::WriteOp;
use crate::event::bus::create_event_bus_with_capacity;
use nodedb_physical::physical_plan::{EdgePrecondition, GraphOp};
use nodedb_types::{RlsWriteCheck, Surrogate};

use super::super::shared::EdgePutParams;
use super::super::shared::test_support::{affected_count, make_core, make_task_with_lsn};

/// Compiled filters equivalent to a `FOR WRITE` policy on `owner`.
fn owner_write_check(owner: &str) -> Vec<u8> {
    let filter = crate::bridge::scan_filter::ScanFilter {
        field: "owner".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy filter")
}

/// The stored property map `{"owner": owner}`, as plain MessagePack.
fn owner_properties(owner: &str) -> Vec<u8> {
    nodedb_types::json_msgpack::json_to_msgpack(&serde_json::json!({ "owner": owner }))
        .expect("encode properties")
}

/// The delete is decided against the edge's STORED property object before
/// the tombstone is written, so a rejected delete leaves the edge in place.
#[test]
fn edge_delete_rejected_by_the_write_policy_leaves_the_edge() {
    let mut h = make_core();
    let put_task = make_task_with_lsn(90);
    assert_eq!(
        h.core
            .execute_edge_put(
                &put_task,
                EdgePutParams {
                    tid: 1,
                    collection: "knows",
                    src_id: "a",
                    label: "KNOWS",
                    dst_id: "b",
                    edge_id: "",
                    properties: &owner_properties("alice"),
                    src_surrogate: Surrogate::new(1),
                    dst_surrogate: Surrogate::new(2),
                    valid_from_ms: None,
                    valid_until_ms: None,
                },
            )
            .status,
        Status::Ok
    );

    let check = RlsWriteCheck::Predicate(owner_write_check("mallory"));
    let del_task = make_task_with_lsn(91);
    let resp = h.core.execute_edge_delete(
        &del_task,
        EdgeDeleteParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            rls_write_check: &check,
            precondition: &EdgePrecondition::Unconditional,
        },
    );
    assert_eq!(resp.status, Status::Error);
    assert!(
        h.core
            .edge_store
            .get_edge(
                crate::types::DatabaseId::DEFAULT.as_u64(),
                TenantId::new(1),
                "knows",
                "a",
                "KNOWS",
                "b",
            )
            .expect("read edge back")
            .is_some(),
        "a refused delete must leave the edge present"
    );
}

/// …and a policy the stored properties satisfy lets the delete through, and
/// reports the one edge it removed.
#[test]
fn edge_delete_admitted_by_the_write_policy_applies() {
    let mut h = make_core();
    let put_task = make_task_with_lsn(92);
    assert_eq!(
        h.core
            .execute_edge_put(
                &put_task,
                EdgePutParams {
                    tid: 1,
                    collection: "knows",
                    src_id: "a",
                    label: "KNOWS",
                    dst_id: "b",
                    edge_id: "",
                    properties: &owner_properties("alice"),
                    src_surrogate: Surrogate::new(1),
                    dst_surrogate: Surrogate::new(2),
                    valid_from_ms: None,
                    valid_until_ms: None,
                },
            )
            .status,
        Status::Ok
    );

    let check = RlsWriteCheck::Predicate(owner_write_check("alice"));
    let del_task = make_task_with_lsn(93);
    let resp = h.core.execute_edge_delete(
        &del_task,
        EdgeDeleteParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            rls_write_check: &check,
            precondition: &EdgePrecondition::Unconditional,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(affected_count(&resp), 1, "the live edge was removed");
}

/// Deleting an edge that was never written affects nothing.
#[test]
fn edge_delete_of_an_absent_edge_reports_zero_affected() {
    let mut h = make_core();
    let no_policy = RlsWriteCheck::NoPolicyApplies;
    let del_task = make_task_with_lsn(94);
    let resp = h.core.execute_edge_delete(
        &del_task,
        EdgeDeleteParams {
            tid: 1,
            collection: "knows",
            src_id: "ghost-a",
            label: "KNOWS",
            dst_id: "ghost-b",
            edge_id: "",
            src_surrogate: Surrogate::new(3),
            dst_surrogate: Surrogate::new(4),
            rls_write_check: &no_policy,
            precondition: &EdgePrecondition::Unconditional,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(
        affected_count(&resp),
        0,
        "there was never an edge to remove"
    );
}

#[test]
fn edge_delete_emits_cdc_delete_on_its_collection() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
    let mut h = make_core();
    h.core
        .set_event_producer(producers.pop().expect("producer"));

    // Seed the edge so the delete has something to remove.
    let put_task = make_task_with_lsn(80);
    assert_eq!(
        h.core
            .execute_edge_put(
                &put_task,
                EdgePutParams {
                    tid: 1,
                    collection: "knows",
                    src_id: "a",
                    label: "KNOWS",
                    dst_id: "b",
                    edge_id: "",
                    properties: b"",
                    src_surrogate: Surrogate::new(1),
                    dst_surrogate: Surrogate::new(2),
                    valid_from_ms: None,
                    valid_until_ms: None,
                },
            )
            .status,
        Status::Ok
    );
    let _ = consumers[0].try_recv(); // drain the put event

    let del_task = make_task_with_lsn(81);
    // This test exercises CDC emission on delete, not the RLS write gate,
    // so it carries no policy — mirrors the old empty-slice "admits
    // everything" convention.
    let no_policy = RlsWriteCheck::NoPolicyApplies;
    let resp = h.core.execute_edge_delete(
        &del_task,
        EdgeDeleteParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            rls_write_check: &no_policy,
            precondition: &EdgePrecondition::Unconditional,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(affected_count(&resp), 1);

    let event = consumers[0]
        .try_recv()
        .expect("edge delete must emit a CDC WriteEvent");
    assert_eq!(event.collection.as_ref(), "knows");
    assert_eq!(
        event.row_id.as_str(),
        crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b").as_str()
    );
    assert_eq!(event.op, WriteOp::Delete);
    let crate::event::types::RowId::Edge(edge) = &event.row_id else {
        panic!("an edge delete names an edge row");
    };
    assert_eq!(edge.src_surrogate(), Surrogate::new(1));
    assert_eq!(edge.dst_surrogate(), Surrogate::new(2));
}

fn put_owned(core: &mut CoreLoop, lsn: u64, dst: &str, owner: &str) {
    let response = core.execute_edge_put(
        &make_task_with_lsn(lsn),
        EdgePutParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: dst,
            edge_id: "",
            properties: &owner_properties(owner),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
}

fn edge_is_live(core: &CoreLoop, dst: &str) -> bool {
    core.edge_store
        .get_edge(
            crate::types::DatabaseId::DEFAULT.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            dst,
        )
        .expect("read edge back")
        .is_some()
}

fn delete_if(core: &mut CoreLoop, lsn: u64, precondition: &EdgePrecondition) -> Response {
    core.execute_edge_delete(
        &make_task_with_lsn(lsn),
        EdgeDeleteParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            rls_write_check: &RlsWriteCheck::decided_earlier_in_request(),
            precondition,
        },
    )
}

/// The precondition the read-only pass answers for `a -> b` under a policy
/// that admits `owner`.
fn resolve_owned(core: &mut CoreLoop, lsn: u64, owner: &str) -> EdgePrecondition {
    let response = core.execute_edge_delete_resolve(
        &make_task_with_lsn(lsn),
        1,
        &GraphOp::EdgeDelete {
            collection: nodedb_types::QualifiedCollection::new(
                crate::types::DatabaseId::DEFAULT,
                "knows",
            ),
            src_id: "a".into(),
            label: "KNOWS".into(),
            dst_id: "b".into(),
            edge_id: String::new(),
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            rls_write_check: RlsWriteCheck::Predicate(owner_write_check(owner)),
            precondition: EdgePrecondition::Unconditional,
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    zerompk::from_msgpack(response.payload.as_bytes()).expect("decode the pre-image")
}

/// An edge rewritten after the policy decision stays, and the caller is told
/// to decide again.
#[test]
fn a_delete_decided_against_an_older_image_is_refused() {
    let mut h = make_core();
    put_owned(&mut h.core, 100, "b", "alice");
    let decided = resolve_owned(&mut h.core, 101, "alice");
    assert_eq!(decided, EdgePrecondition::Holds(owner_properties("alice")));

    put_owned(&mut h.core, 102, "b", "bob");
    let refused = delete_if(&mut h.core, 103, &decided);
    assert_eq!(
        refused.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert!(edge_is_live(&h.core, "b"));

    let current = EdgePrecondition::Holds(owner_properties("bob"));
    let applied = delete_if(&mut h.core, 104, &current);
    assert_eq!(applied.status, Status::Ok, "{:?}", applied.error_code);
    assert_eq!(affected_count(&applied), 1);
    assert!(!edge_is_live(&h.core, "b"));
}

#[test]
fn a_delete_that_requires_an_absent_edge_keeps_a_live_one() {
    let mut h = make_core();
    let absent = delete_if(&mut h.core, 110, &EdgePrecondition::Absent);
    assert_eq!(absent.status, Status::Ok, "{:?}", absent.error_code);
    assert_eq!(affected_count(&absent), 0);

    put_owned(&mut h.core, 111, "b", "alice");
    let refused = delete_if(&mut h.core, 112, &EdgePrecondition::Absent);
    assert_eq!(
        refused.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert!(edge_is_live(&h.core, "b"));
}

fn batched(dst: &str, precondition: EdgePrecondition) -> nodedb_physical::physical_plan::BatchEdge {
    nodedb_physical::physical_plan::BatchEdge {
        collection: nodedb_types::QualifiedCollection::new(
            crate::types::DatabaseId::DEFAULT,
            "knows",
        ),
        src_id: "a".into(),
        label: "KNOWS".into(),
        dst_id: dst.into(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition,
    }
}

/// One changed edge refuses the batch before any tombstone. An edge the
/// batch names twice is no change.
#[test]
fn a_batch_with_one_changed_edge_deletes_none() {
    let mut h = make_core();
    put_owned(&mut h.core, 120, "b", "alice");
    put_owned(&mut h.core, 121, "c", "bob");
    let holds = |owner: &str| EdgePrecondition::Holds(owner_properties(owner));

    let refused = h.core.execute_edge_delete_batch(
        &make_task_with_lsn(122),
        1,
        &[batched("b", holds("alice")), batched("c", holds("alice"))],
    );
    assert_eq!(
        refused.error_code.as_deref(),
        Some(&ErrorCode::OllpRetryRequired)
    );
    assert!(edge_is_live(&h.core, "b"));
    assert!(edge_is_live(&h.core, "c"));

    let applied = h.core.execute_edge_delete_batch(
        &make_task_with_lsn(123),
        1,
        &[batched("b", holds("alice")), batched("b", holds("alice"))],
    );
    assert_eq!(applied.status, Status::Ok, "{:?}", applied.error_code);
    assert_eq!(affected_count(&applied), 1);
    assert!(!edge_is_live(&h.core, "b"));
}
