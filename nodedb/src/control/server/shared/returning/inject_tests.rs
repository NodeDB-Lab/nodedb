use super::*;
use nodedb_physical::physical_plan::{DocumentOp, ReturningColumns};
use nodedb_types::{DatabaseId, QualifiedCollection};

/// An `INSERT ... SELECT` carries the clause, so the attach step places
/// it on the plan instead of refusing the statement.
#[test]
fn an_insert_select_plan_carries_the_clause() {
    let mut plan = PhysicalPlan::Document(DocumentOp::InsertSelect {
        target_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "dst"),
        source: nodedb_physical::physical_plan::RowSource::whole_collection(
            QualifiedCollection::new(DatabaseId::DEFAULT, "src"),
        ),
        returning: None,
        rls_filters: Vec::new(),
    });
    let spec = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    inject_returning_spec(&mut plan, spec.clone());
    assert_eq!(
        plan.returning_target().map(|(_, carried)| carried.clone()),
        Some(spec)
    );
}
