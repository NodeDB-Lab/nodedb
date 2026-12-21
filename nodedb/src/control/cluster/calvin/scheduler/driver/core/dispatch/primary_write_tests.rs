use super::*;
use nodedb_physical::physical_plan::{CrdtOp, KvOp};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "c")
}

/// A routed constraint set is the slice's primary write, and it changes
/// no row. Its install raises no write mark.
#[test]
fn only_a_slice_that_changes_a_row_raises_the_write_mark() {
    let set = PhysicalPlan::Crdt(CrdtOp::SetConstraints {
        collection: collection(),
        constraint_version: 1,
        constraints: Vec::new(),
    });
    let put = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: collection(),
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(!plans_raise_write_mark(std::slice::from_ref(&set), true));
    assert!(plans_raise_write_mark(std::slice::from_ref(&put), true));
    assert!(!plans_raise_write_mark(&[put], false));
}
