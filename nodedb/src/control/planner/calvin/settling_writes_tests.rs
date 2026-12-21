use nodedb_physical::physical_task::PostSetOp;

use super::*;
use crate::control::server::shared::session::read_set::EngineTag;
use crate::types::{DatabaseId, TenantId, VShardId};

fn task(plan: PhysicalPlan) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan,
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

fn truncate() -> PhysicalTask {
    task(PhysicalPlan::Document(DocumentOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "postings"),
        restart_identity: false,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
    }))
}

fn balance_delta() -> PhysicalTask {
    task(PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "0a".to_owned(),
        surrogate: nodedb_types::Surrogate::new(1),
        column: "balance".to_owned(),
        delta: "5".to_owned(),
        join_column: "account_id".to_owned(),
        join_value: "acc".to_owned(),
        declared_primary_key: None,
    }))
}

fn bulk_delete() -> PhysicalTask {
    task(PhysicalPlan::Document(DocumentOp::BulkDelete {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "postings"),
        filters: Vec::new(),
        returning: None,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: nodedb_types::SystemTimeScope::Current,
        limit: None,
    }))
}

fn fees_delta() -> PhysicalTask {
    task(PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: nodedb_types::QualifiedCollection::new(DatabaseId::DEFAULT, "accounts"),
        document_id: "0a".to_owned(),
        surrogate: nodedb_types::Surrogate::new(1),
        column: "fees".to_owned(),
        delta: "5".to_owned(),
        join_column: "account_id".to_owned(),
        join_value: "acc".to_owned(),
        declared_primary_key: None,
    }))
}

fn row_read(surrogate: u32) -> ReadSetEntry {
    ReadSetEntry {
        key: ReadKey::Point {
            repr: ReadPoint::Surrogate(surrogate),
        },
        ..settlement_read()
    }
}

fn message(result: crate::Result<()>) -> String {
    match result {
        Err(Error::FeatureNotSupported { detail }) => detail,
        other => panic!("a FeatureNotSupported refusal, got {other:?}"),
    }
}

#[test]
fn two_deltas_of_one_balance_beside_a_predicate_write_are_refused() {
    let tasks = [bulk_delete(), balance_delta(), balance_delta()];
    assert!(message(refuse_several_settling_writes(&tasks)).contains(SEVERAL_WRITES_REFUSAL));
}

#[test]
fn two_deltas_of_one_balance_beside_a_truncate_are_refused() {
    let tasks = [truncate(), balance_delta(), balance_delta()];
    assert!(message(refuse_several_settling_writes(&tasks)).contains(SEVERAL_WRITES_REFUSAL));
}

#[test]
fn two_sum_columns_of_one_row_are_not_refused() {
    let tasks = [bulk_delete(), balance_delta(), fees_delta()];
    assert!(refuse_several_settling_writes(&tasks).is_ok());
}

#[test]
fn two_inserts_of_one_balance_are_not_refused() {
    let tasks = [balance_delta(), balance_delta()];
    assert!(refuse_several_settling_writes(&tasks).is_ok());
}

#[test]
fn plain_predicate_writes_are_not_refused() {
    let tasks = [bulk_delete(), bulk_delete()];
    assert!(refuse_several_settling_writes(&tasks).is_ok());
}

#[test]
fn a_row_settled_twice_is_refused() {
    let reads = [row_read(7), row_read(7)];
    assert!(message(refuse_repeated_settled_rows(&reads)).contains(SAME_ROW_WRITES_REFUSAL));
}

#[test]
fn two_settled_rows_are_not_refused() {
    let reads = [row_read(7), row_read(8)];
    assert!(refuse_repeated_settled_rows(&reads).is_ok());
}

#[test]
fn two_predicate_reads_of_one_collection_are_not_refused() {
    let reads = [settlement_read(), settlement_read()];
    assert!(refuse_repeated_settled_rows(&reads).is_ok());
}

fn settlement_read() -> ReadSetEntry {
    ReadSetEntry {
        engine: EngineTag::Document,
        database_id: DatabaseId::DEFAULT,
        tenant_id: TenantId::new(1),
        collection: "postings".to_owned(),
        key: ReadKey::Predicate,
        observed_at: Some(42),
        home: None,
    }
}

#[test]
fn a_shipped_delta_needs_the_scheduler() {
    assert!(ships_balance_delta(&[truncate(), balance_delta()], &[]));
}

#[test]
fn a_zero_net_settlement_ships_no_task_and_still_needs_the_scheduler() {
    assert!(ships_balance_delta(&[truncate()], &[settlement_read()]));
}

#[test]
fn an_unsettled_request_can_forward() {
    assert!(!ships_balance_delta(&[truncate()], &[]));
}
