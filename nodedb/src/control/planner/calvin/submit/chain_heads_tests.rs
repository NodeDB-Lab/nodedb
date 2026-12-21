use nodedb_physical::physical_plan::DocumentOp;
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate};

use super::*;

fn coll(name: &str) -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, name)
}

fn insert(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: coll(collection),
        document_id: "r1".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// Only a chained collection the plans write locks whole, once.
#[test]
fn a_chained_collection_locks_whole_once() {
    let ledger = coll("ledger").to_string();
    let plans = [insert("ledger"), insert("ledger"), insert("orders")];
    let sets = chain_head_sets(&plans, |collection| Ok(collection == ledger)).expect("sets");
    assert_eq!(
        sets,
        vec![EngineKeySet::Collection {
            collection: ledger.clone(),
            vshards: SortedVec::new(Vec::new()),
        }]
    );
}

#[test]
fn plans_with_no_chained_collection_lock_nothing() {
    let plans = [insert("orders")];
    assert!(
        chain_head_sets(&plans, |_| Ok(false))
            .expect("sets")
            .is_empty()
    );
}

/// A catalog that cannot be read fails the stamp: an unread flag never
/// drops the lock.
#[test]
fn a_catalog_error_fails_the_stamp() {
    let plans = [insert("ledger")];
    let failed = chain_head_sets(&plans, |_| {
        Err(crate::Error::Internal {
            detail: "catalog unreadable".into(),
        })
    });
    assert!(failed.is_err());
}
