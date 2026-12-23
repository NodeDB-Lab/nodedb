use std::sync::Arc;

use nodedb_physical::physical_plan::{DeclaredColumn, KvDeclaredColumns};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

fn state() -> (Arc<SharedState>, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tempdir");
    let wal = Arc::new(WalManager::open_for_testing(&dir.path().join("wal")).expect("wal"));
    let (dispatcher, _sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("state");
    (state, dir)
}

fn put(declared_columns: KvDeclaredColumns) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "kv"),
        declared_columns,
        key: b"k".to_vec(),
        value: b"v".to_vec(),
        ttl_ms: 0,
        surrogate: Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

fn columns_of(plan: &PhysicalPlan) -> KvDeclaredColumns {
    let PhysicalPlan::Kv(op) = plan else {
        panic!("a KV plan");
    };
    op.declared_columns().expect("a re-typing write").1.clone()
}

/// An applied replicated entry arrives resolved. This node's catalog,
/// which declares nothing here, never replaces the proposer's columns.
#[test]
fn resolved_columns_are_never_resolved_again() {
    let (state, _dir) = state();
    let carried = KvDeclaredColumns::resolved(vec![
        DeclaredColumn::from_declared("value", "INT").expect("int"),
    ]);
    let mut plan = put(carried.clone());
    let changed =
        resolve_kv_declared_columns(&state, TenantId::new(1), &mut plan).expect("resolve");
    assert!(!changed, "a resolved set stays as it is");
    assert_eq!(columns_of(&plan), carried);
}

/// A staged write reaches the core resolved. A resolve part's plans are
/// left as they are: the core reads no columns from them.
#[test]
fn a_staged_write_resolves_and_a_resolve_part_is_left_alone() {
    let (state, _dir) = state();
    let mut staged = PhysicalPlan::Meta(MetaOp::StageWrite {
        plan: Box::new(put(KvDeclaredColumns::pending())),
        check_facts: Vec::new(),
    });
    assert!(
        resolve_kv_declared_columns(&state, TenantId::new(1), &mut staged).expect("resolve"),
        "the staged write resolves"
    );
    let PhysicalPlan::Meta(MetaOp::StageWrite { plan, .. }) = &staged else {
        panic!("a staged write");
    };
    assert_eq!(columns_of(plan), KvDeclaredColumns::none());

    let mut resolve = PhysicalPlan::Meta(MetaOp::ResolveTxnPart {
        txn_id: nodedb_types::id::TxnId::new(3),
        plans: vec![put(KvDeclaredColumns::pending())],
        part: 0,
        max_part_bytes: 1024,
    });
    assert!(
        !resolve_kv_declared_columns(&state, TenantId::new(1), &mut resolve).expect("resolve"),
        "a resolve part reads no catalog"
    );
}

#[test]
fn pending_columns_resolve_from_the_catalog() {
    let (state, _dir) = state();
    let mut plan = put(KvDeclaredColumns::pending());
    assert!(resolve_kv_declared_columns(&state, TenantId::new(1), &mut plan).expect("resolve"));
    assert_eq!(
        columns_of(&plan),
        KvDeclaredColumns::none(),
        "a collection the catalog does not hold declares no columns"
    );
}
