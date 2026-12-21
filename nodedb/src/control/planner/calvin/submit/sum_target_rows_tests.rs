use nodedb_physical::physical_plan::{DocumentOp, ResolvedSumTarget};
use nodedb_types::{CollectionKey, DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;

fn insert(collection: &str, targets: Vec<ResolvedSumTarget>) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        document_id: "r1".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: targets,
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// A target collection on the vShard of `source`.
fn co_resident_target(source: &str) -> String {
    let key = CollectionKey::from_bare(DatabaseId::DEFAULT, source);
    (0..)
        .map(|n| format!("totals_{n}"))
        .find(|name| crate::query::sum_target_is_co_resident(key, name))
        .expect("a co-resident target")
}

/// A fold on the source's vShard locks its target row. A period-lock
/// reference row in the same slot is no write key.
#[test]
fn a_co_resident_fold_locks_its_target_row() {
    let target = co_resident_target("journal");
    let plans = [insert(
        "journal",
        vec![
            ResolvedSumTarget::new(&target, "a1", Surrogate::new(9)),
            ResolvedSumTarget::new("periods", "2024-Q1", Surrogate::new(7)),
        ],
    )];
    let sets = sum_target_row_sets(DatabaseId::DEFAULT, &plans, |_| {
        Ok(Some("periods".to_string()))
    })
    .expect("sets");
    assert_eq!(
        sets,
        vec![EngineKeySet::Document {
            collection: target,
            surrogates: SortedVec::new(vec![9]),
        }]
    );
}

#[test]
fn a_write_with_no_fold_locks_nothing() {
    let plans = [insert("journal", Vec::new())];
    let sets = sum_target_row_sets(DatabaseId::DEFAULT, &plans, |_| Ok(None)).expect("sets");
    assert!(sets.is_empty());
}
