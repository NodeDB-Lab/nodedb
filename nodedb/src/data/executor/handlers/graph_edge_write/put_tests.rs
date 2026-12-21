use super::*;
use crate::bridge::envelope::Status;
use crate::event::WriteOp;
use crate::event::bus::create_event_bus_with_capacity;
use crate::types::Lsn;
use nodedb_types::Surrogate;

use super::super::shared::test_support::{affected_count, make_core, make_task_with_lsn};

#[test]
fn edge_put_emits_cdc_insert_on_its_collection() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 64);
    let mut h = make_core();
    h.core
        .set_event_producer(producers.pop().expect("producer"));

    let task = make_task_with_lsn(77);
    let resp = h.core.execute_edge_put(
        &task,
        EdgePutParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            properties: b"w=1",
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert_eq!(resp.status, Status::Ok);
    assert_eq!(affected_count(&resp), 1, "a put always affects one edge");

    let event = consumers[0]
        .try_recv()
        .expect("edge put must emit a CDC WriteEvent");
    assert_eq!(event.collection.as_ref(), "knows");
    assert_eq!(
        event.row_id.as_str(),
        crate::event::graph_cdc::edge_row_id("a", "KNOWS", "b").as_str()
    );
    assert_eq!(event.op, WriteOp::Insert);
    assert_eq!(
        event.lsn,
        Lsn::new(77),
        "event LSN matches the edge's WAL LSN"
    );
    assert_eq!(event.new_value.as_deref(), Some(b"w=1".as_slice()));
}

/// A CSR refusal after the edge store took the version takes the version
/// back out, and the answer keeps the CSR error's typed code.
#[test]
fn a_reversed_edge_write_leaves_no_version_and_keeps_the_typed_code() {
    use crate::data::executor::handlers::transaction::undo::edge_write::EdgeTarget;
    use crate::engine::graph::edge_store::{EdgeRef, VersionStamp};

    let mut h = make_core();
    let task = make_task_with_lsn(79);
    let database_id = task.request.database_id;
    let target = EdgeTarget {
        database_id: database_id.as_u64(),
        tid: 1,
        collection: "knows",
        src_id: "a",
        label: "KNOWS",
        dst_id: "b",
        edge_id: "",
    };
    let csr_prior = h.core.capture_edge_csr(&target);
    let version = h
        .core
        .edge_store
        .put_edge_version_recorded(
            EdgeRef::new(database_id, TenantId::new(1), "knows", "a", "KNOWS", "b")
                .with_surrogates(Surrogate::new(1), Surrogate::new(2)),
            b"w=1",
            VersionStamp::at(100),
            100,
            i64::MAX,
            true,
        )
        .expect("put edge version");

    let code = h.core.reverse_edge_write(
        target.undo(version, csr_prior),
        nodedb_graph::GraphError::RebuildInProgress,
    );

    assert!(
        matches!(code, ErrorCode::ObjectNotInPrerequisiteState { .. }),
        "{code:?}"
    );
    let stored = h
        .core
        .edge_store
        .get_edge(
            database_id.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            "b",
        )
        .expect("edge lookup");
    assert!(stored.is_none(), "the reversed version is gone");
}

/// An endpoint under `Surrogate::ZERO` names no node: the put is refused
/// and no edge version is written.
#[test]
fn an_edge_put_with_an_unbound_endpoint_is_refused_and_writes_nothing() {
    let mut h = make_core();
    let task = make_task_with_lsn(78);
    let resp = h.core.execute_edge_put(
        &task,
        EdgePutParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            properties: b"w=1",
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::ZERO,
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::RejectedPrevalidation { .. })
    ));
    let stored = h
        .core
        .edge_store
        .get_edge(
            task.request.database_id.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            "b",
        )
        .expect("edge lookup");
    assert!(stored.is_none(), "a refused put writes no edge");
}

/// Properties over the row image limit refuse the put with SQLSTATE
/// 54000 before any version is written.
#[test]
fn an_edge_put_with_properties_over_the_row_limit_writes_nothing() {
    use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;

    let mut h = make_core();
    let task = make_task_with_lsn(80);
    let properties = vec![0x80; nodedb_types::MAX_ROW_IMAGE_BYTES + 1];
    let resp = h.core.execute_edge_put(
        &task,
        EdgePutParams {
            tid: 1,
            collection: "knows",
            src_id: "a",
            label: "KNOWS",
            dst_id: "b",
            edge_id: "",
            properties: &properties,
            src_surrogate: Surrogate::new(1),
            dst_surrogate: Surrogate::new(2),
            valid_from_ms: None,
            valid_until_ms: None,
        },
    );
    assert_eq!(resp.status, Status::Error);
    let code = resp.error_code.as_deref().expect("error code");
    assert!(
        matches!(code, ErrorCode::ProgramLimitExceeded { .. }),
        "{code:?}"
    );
    assert_eq!(error_code_to_sqlstate(code).1, "54000");
    assert!(resp.write_set.is_empty(), "a refused put reports no edge");
    let stored = h
        .core
        .edge_store
        .get_edge(
            task.request.database_id.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            "b",
        )
        .expect("edge lookup");
    assert!(stored.is_none(), "a refused put writes no edge");
}
