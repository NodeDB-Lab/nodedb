use super::*;
use crate::types::{TenantId, VShardId};
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};

fn doc_insert_task(vshard: u32) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(vshard),
        database_id: crate::types::DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: nodedb_types::QualifiedCollection::new(
                crate::types::DatabaseId::DEFAULT,
                &format!("col_{vshard}"),
            ),
            document_id: "id1".to_owned(),
            surrogate: nodedb_types::Surrogate::new(1),
            value: vec![],
            if_absent: false,
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn scan_task(vshard: u32) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(vshard),
        database_id: crate::types::DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(
                crate::types::DatabaseId::DEFAULT,
                &format!("col_{vshard}"),
            ),
            filters: vec![],
            rls_filters: vec![],
            limit: 0,
            offset: 0,
            sort_keys: vec![],
            distinct: false,
            projection: vec![],
            computed_columns: vec![],
            window_functions: vec![],
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn preamble_static_strict_format() {
    let tasks = vec![doc_insert_task(3), doc_insert_task(7)];
    let preamble = calvin_explain_preamble(&tasks, CrossShardTxnMode::Strict, None)
        .expect("multi-shard should produce preamble");
    assert!(
        preamble.starts_with("Calvin static dispatch"),
        "unexpected preamble: {preamble}"
    );
    assert!(
        preamble.contains("3"),
        "should contain vshard 3: {preamble}"
    );
    assert!(
        preamble.contains("7"),
        "should contain vshard 7: {preamble}"
    );
    assert!(preamble.contains("mode: strict"), "{preamble}");
    assert!(
        preamble.contains("epoch: <assigned by sequencer at admission>"),
        "preamble must include sequencer epoch placeholder: {preamble}"
    );
    assert!(
        preamble.contains("position: <assigned by sequencer>"),
        "preamble must include sequencer position placeholder: {preamble}"
    );
}

#[test]
fn preamble_dependent_strict_format() {
    let tasks = vec![doc_insert_task(3), doc_insert_task(7)];
    let preamble = calvin_explain_preamble(&tasks, CrossShardTxnMode::Strict, Some(42))
        .expect("multi-shard should produce preamble");
    assert!(
        preamble.starts_with("Calvin dependent-read dispatch (OLLP)"),
        "unexpected preamble: {preamble}"
    );
    assert!(
        preamble.contains("predicted_read_set_size: 42"),
        "{preamble}"
    );
    assert!(preamble.contains("mode: strict"), "{preamble}");
    assert!(
        preamble.contains("epoch: <assigned by sequencer at admission>"),
        "preamble must include epoch placeholder: {preamble}"
    );
}

#[test]
fn preamble_best_effort_marks_non_atomic() {
    let tasks = vec![doc_insert_task(3), doc_insert_task(7)];
    let preamble = calvin_explain_preamble(&tasks, CrossShardTxnMode::BestEffortNonAtomic, None)
        .expect("multi-shard should produce preamble");
    assert!(
        preamble.contains("[NON-ATOMIC]"),
        "best-effort preamble must contain [NON-ATOMIC]: {preamble}"
    );
    assert!(
        preamble.contains("mode: best_effort_non_atomic"),
        "{preamble}"
    );
    assert!(
        preamble.contains("epoch: <assigned by sequencer at admission>"),
        "preamble must include epoch placeholder: {preamble}"
    );
}

#[test]
fn preamble_single_shard_returns_none() {
    let tasks = vec![doc_insert_task(5), scan_task(5)];
    let preamble = calvin_explain_preamble(&tasks, CrossShardTxnMode::Strict, None);
    assert!(
        preamble.is_none(),
        "single-shard should return None, got {preamble:?}"
    );
}

#[test]
fn preamble_all_reads_returns_none() {
    let tasks = vec![scan_task(3), scan_task(7)];
    let preamble = calvin_explain_preamble(&tasks, CrossShardTxnMode::Strict, None);
    assert!(
        preamble.is_none(),
        "all-reads (no writes) should return None, got {preamble:?}"
    );
}
