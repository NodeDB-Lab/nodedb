use super::*;
use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::id::VShardId;
use nodedb_types::{QualifiedCollection, RlsWriteCheck, SystemTimeScope};

fn bulk_delete(db: DatabaseId, name: &str) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: db,
        plan: PhysicalPlan::Document(DocumentOp::BulkDelete {
            collection: QualifiedCollection::new(db, name),
            filters: Vec::new(),
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            declared_primary_key: None,
            system_time: SystemTimeScope::Current,
            limit: None,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

#[test]
fn the_gate_database_wins_over_the_first_recon_task_of_a_mixed_batch() {
    let first = DatabaseId::new(1);
    let matched = DatabaseId::new(2);
    let tasks = vec![bulk_delete(first, "plain"), bulk_delete(matched, "edges")];
    assert_eq!(recon_database_of(Some(matched), &tasks), Some(matched));
    assert_eq!(recon_database_of(None, &tasks), Some(first));
    assert_eq!(recon_database_of(None, &[]), None);
}
