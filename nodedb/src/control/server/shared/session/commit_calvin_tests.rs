use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan, ReturningColumns, ReturningSpec};
use nodedb_physical::physical_task::PostSetOp;
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;
use crate::types::{TenantId, VShardId};

fn task(spec: Option<ReturningSpec>) -> PhysicalTask {
    PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::DEFAULT,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "orders"),
            document_id: "o1".into(),
            value: Vec::new(),
            if_absent: false,
            surrogate: Surrogate::new(1),
            returning: spec,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    }
}

/// A buffered write commits with no `RETURNING` clause. A write with
/// no `RETURNING` is unchanged.
#[test]
fn buffered_writes_commit_with_no_returning() {
    let mut tasks = vec![
        task(Some(ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: Some(ReturningColumns::Star),
        })),
        task(None),
    ];
    strip_returning(&mut tasks);
    assert!(tasks[0].plan.returning_target().is_none());
    assert!(tasks[1].plan.returning_target().is_none());
}
