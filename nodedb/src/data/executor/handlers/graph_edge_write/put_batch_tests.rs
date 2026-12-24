use crate::bridge::envelope::{ErrorCode, Status};
use crate::types::TenantId;
use nodedb_physical::physical_plan::BatchEdge;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::super::shared::test_support::{make_core, make_task_with_lsn};

fn edge(src: &str, dst: &str) -> BatchEdge {
    BatchEdge {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "knows"),
        src_id: src.to_string(),
        label: "KNOWS".to_string(),
        dst_id: dst.to_string(),
        edge_id: String::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
        properties: Vec::new(),
        precondition: nodedb_physical::physical_plan::EdgePrecondition::Unconditional,
    }
}

/// A node deleted from another collection is not dangling here: a row
/// delete scopes the tracker to its own collection.
#[test]
fn a_node_deleted_in_another_collection_is_not_dangling() {
    let mut h = make_core();
    h.core
        .mark_node_deleted(DatabaseId::DEFAULT.as_u64(), 1, "users", "gone");
    let task = make_task_with_lsn(9);
    let resp = h
        .core
        .execute_edge_put_batch(&task, 1, &[edge("c", "gone")]);
    assert_eq!(resp.status, Status::Ok, "{resp:?}");
}

/// The funnel cancels the batch's record on a dangling refusal, so the
/// refusal must leave no edge of the batch behind.
#[test]
fn a_dangling_edge_late_in_the_batch_writes_no_edge() {
    let mut h = make_core();
    h.core
        .mark_node_deleted(DatabaseId::DEFAULT.as_u64(), 1, "knows", "gone");
    let task = make_task_with_lsn(9);
    let edges = vec![edge("a", "b"), edge("c", "gone")];

    let resp = h.core.execute_edge_put_batch(&task, 1, &edges);

    assert_eq!(resp.status, Status::Error);
    assert!(matches!(
        resp.error_code.as_deref(),
        Some(ErrorCode::RejectedDanglingEdge { missing_node }) if missing_node == "gone"
    ));
    let first = h
        .core
        .edge_store
        .get_edge(
            DatabaseId::DEFAULT.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            "b",
        )
        .expect("read edge");
    assert!(
        first.is_none(),
        "the edge before the dangling one is not written"
    );
}

/// One edge with properties over the row image limit refuses the batch
/// with SQLSTATE 54000, and no edge of the batch is written.
#[test]
fn an_edge_over_the_row_limit_late_in_the_batch_writes_no_edge() {
    use crate::control::server::shared::ddl::sqlstate::error_code_to_sqlstate;

    let mut h = make_core();
    let task = make_task_with_lsn(10);
    let mut large = edge("c", "d");
    large.properties = vec![0x80; nodedb_types::MAX_ROW_IMAGE_BYTES + 1];
    let edges = vec![edge("a", "b"), large];

    let resp = h.core.execute_edge_put_batch(&task, 1, &edges);

    assert_eq!(resp.status, Status::Error);
    let code = resp.error_code.as_deref().expect("error code");
    assert!(
        matches!(code, ErrorCode::ProgramLimitExceeded { .. }),
        "{code:?}"
    );
    assert_eq!(error_code_to_sqlstate(code).1, "54000");
    assert!(resp.write_set.is_empty(), "a refused batch reports no edge");
    let first = h
        .core
        .edge_store
        .get_edge(
            DatabaseId::DEFAULT.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            "b",
        )
        .expect("read edge");
    assert!(first.is_none(), "no edge of the refused batch is written");
}

/// An edge refused after an earlier edge landed takes the earlier edge
/// back: the refusal is definite, carries no write set, and leaves the
/// edge store and the CSR as the batch found them.
#[test]
fn an_edge_refused_after_one_landed_takes_the_landed_edge_back() {
    let mut h = make_core();
    let task = make_task_with_lsn(11);
    // An end of valid time before any write's start: the second edge is
    // refused only once its version stamp is decided, after the first
    // edge is written.
    let mut empty = edge("c", "d");
    empty.valid_until_ms = Some(i64::MIN);
    let edges = vec![edge("a", "b"), empty];

    let resp = h.core.execute_edge_put_batch(&task, 1, &edges);

    assert_eq!(resp.status, Status::Error);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::BadRequest { .. })
        ),
        "a definite refusal: {:?}",
        resp.error_code
    );
    assert!(resp.write_set.is_empty(), "a refused batch reports no edge");
    let first = h
        .core
        .edge_store
        .get_edge(
            DatabaseId::DEFAULT.as_u64(),
            TenantId::new(1),
            "knows",
            "a",
            "KNOWS",
            "b",
        )
        .expect("read edge");
    assert!(first.is_none(), "the landed edge is taken back");
    let partition = h.core.csr_partition(DatabaseId::DEFAULT.as_u64(), 1);
    assert!(
        partition.is_none_or(|csr| !csr.contains_node("a") && !csr.contains_node("b")),
        "the CSR holds no node the batch created"
    );
}
