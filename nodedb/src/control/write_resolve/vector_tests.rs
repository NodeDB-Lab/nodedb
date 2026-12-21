use nodedb_physical::physical_plan::{UpdateValue, VectorOp, VectorWriteTargets};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::resolver_for_vector_op;
use crate::bridge::envelope::PhysicalPlan;

fn delete(targets: VectorWriteTargets, check: RlsWriteCheck) -> VectorOp {
    VectorOp::DirectDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        targets,
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: check,
    }
}

fn update(targets: VectorWriteTargets, value: UpdateValue) -> VectorOp {
    VectorOp::DirectUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        targets,
        new_vector: None,
        payload_patch: vec![("n".into(), value)],
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    }
}

fn rows() -> VectorWriteTargets {
    VectorWriteTargets::Surrogates(vec![Surrogate::new(4)])
}

/// A write that names its rows and values logs as it is.
#[test]
fn a_write_naming_rows_and_values_logs_as_it_is() {
    for check in [
        RlsWriteCheck::NoPolicyApplies,
        RlsWriteCheck::decided_earlier_in_request(),
    ] {
        assert!(resolver_for_vector_op(&delete(rows(), check)).is_none());
    }
    let literal = UpdateValue::Literal(vec![0x01]);
    assert!(resolver_for_vector_op(&update(rows(), literal)).is_none());
}

/// A multi-row page resolves with no predicate and no expression: the
/// rows it stores depend on the rows already stored.
#[test]
fn a_page_always_resolves() {
    let page = VectorOp::DirectBatchWrite {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "vecs"),
        field: "emb".into(),
        intent: nodedb_physical::physical_plan::VectorDirectWriteIntent::InsertIfAbsent,
        rows: Vec::new(),
        quantization: nodedb_types::VectorQuantization::None,
        storage_dtype: nodedb_types::VectorStorageDtype::F32,
        payload_indexes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        on_conflict_updates: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
    };
    let resolver = resolver_for_vector_op(&page).expect("a page resolves before logging");
    assert_eq!(resolver.collection(), "vecs");
}

/// A live write predicate, a row predicate, or a patch expression is
/// resolved to rows and values before it is logged.
#[test]
fn anything_replay_evaluates_again_selects_the_resolver() {
    let governed = delete(rows(), RlsWriteCheck::from_injected(vec![1, 2, 3]));
    let by_predicate = delete(
        VectorWriteTargets::Predicate(Vec::new()),
        RlsWriteCheck::NoPolicyApplies,
    );
    let literal = UpdateValue::Literal(vec![0x01]);
    let update_by_predicate = update(VectorWriteTargets::Predicate(Vec::new()), literal);
    let expression = UpdateValue::Expr(nodedb_query::expr::SqlExpr::Column("n".into()));
    let update_by_expression = update(rows(), expression);
    for op in [
        governed,
        by_predicate,
        update_by_predicate,
        update_by_expression,
    ] {
        let resolver = resolver_for_vector_op(&op).expect("the op resolves before logging");
        assert_eq!(resolver.collection(), "vecs");
        assert!(matches!(
            resolver.build_resolve_op(),
            PhysicalPlan::Vector(VectorOp::ResolveDirectWrite(_))
        ));
    }
}
