use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn delete_with(target: ResolvedSumTarget) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e1".into(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: b"e1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: vec![target],
    })
}

#[test]
fn a_target_resolved_by_two_writes_is_listed_once_per_source() {
    let target = ResolvedSumTarget::new("accounts", "a1", Surrogate::new(9));
    let plans = vec![delete_with(target.clone()), delete_with(target.clone())];
    let targets = redo_sum_targets(&plans);
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].collection, "entries");
    assert_eq!(targets[0].resolved, vec![target]);
}

fn insert_deferring(target: ResolvedSumTarget, deferred: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
        document_id: "e2".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(2),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: vec![target],
        deferred_sum_targets: vec![deferred.to_string()],
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// An insert that ships its balance on its own task lends no resolution
/// to the merged table. A delete of the same account in the same
/// transaction ships its own balance too, and the merged table must not
/// tell the install to fold it on the source's core as well.
#[test]
fn a_target_shipped_on_its_own_task_is_not_folded_by_a_sibling_row() {
    let shipped = ResolvedSumTarget::new("accounts", "a1", Surrogate::new(9));
    let plans = vec![
        insert_deferring(shipped, "accounts"),
        PhysicalPlan::Document(DocumentOp::PointDelete {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "entries"),
            document_id: "e1".into(),
            surrogate: Some(Surrogate::new(1)),
            pk_bytes: b"e1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
        }),
    ];
    assert!(redo_sum_targets(&plans).is_empty());
}

/// A deferral names one target collection. The same insert still folds a
/// target it does not defer.
#[test]
fn a_deferral_keeps_the_targets_it_does_not_name() {
    let kept = ResolvedSumTarget::new("audit_totals", "a1", Surrogate::new(7));
    let plan = insert_deferring(kept.clone(), "accounts");
    let targets = redo_sum_targets(&[plan]);
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].resolved, vec![kept]);
}

#[test]
fn a_write_with_no_binding_contributes_nothing() {
    let plan = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "notes"),
        document_id: "n1".into(),
        surrogate: Some(Surrogate::new(1)),
        pk_bytes: b"n1".to_vec(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
    });
    assert!(redo_sum_targets(&[plan]).is_empty());
}
