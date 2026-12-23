use nodedb_physical::physical_plan::{ColumnarOp, ReturningColumns, ReturningSpec};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, SystemTimeScope};

use super::*;

fn ret() -> Option<ReturningSpec> {
    Some(ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    })
}

#[test]
fn columnar_update_and_delete_classify_returning_rows_when_slotted() {
    let collection = QualifiedCollection::new(DatabaseId::DEFAULT, "metrics");
    let make_update = |returning| ColumnarOp::Update {
        collection: collection.clone(),
        filters: Vec::new(),
        updates: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning,
        rls_filters: Vec::new(),
        assigns_key: false,
    };
    let op = make_update(ret());
    assert!(matches!(describe_columnar(&op), PlanKind::ReturningRows));
    assert_eq!(returning_verb_columnar(&op), Some("UPDATE"));
    let op = make_update(None);
    assert!(matches!(
        describe_columnar(&op),
        PlanKind::DmlResult("UPDATE")
    ));
    assert_eq!(returning_verb_columnar(&op), None);

    let make_delete = |returning| ColumnarOp::Delete {
        collection: collection.clone(),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
        returning,
        rls_filters: Vec::new(),
        limit: None,
    };
    let op = make_delete(ret());
    assert!(matches!(describe_columnar(&op), PlanKind::ReturningRows));
    assert_eq!(returning_verb_columnar(&op), Some("DELETE"));
    let op = make_delete(None);
    assert!(matches!(
        describe_columnar(&op),
        PlanKind::DmlResult("DELETE")
    ));
    assert_eq!(returning_verb_columnar(&op), None);
}
