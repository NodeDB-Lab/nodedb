use super::*;
use crate::control::cluster::calvin::scheduler::{
    AcquireOutcome, LockKey, LockManager, LockMode, TxnId,
};
use nodedb_types::{DatabaseId, QualifiedCollection, Surrogate};

const USERS: &str = "users";

fn email_index() -> UniquePath {
    UniquePath {
        name: "users_email".to_owned(),
        path: "$.email".to_owned(),
        is_array: false,
        case_insensitive: true,
    }
}

fn paths(collection: &str) -> crate::Result<Vec<UniquePath>> {
    Ok(if collection == USERS {
        vec![email_index()]
    } else {
        Vec::new()
    })
}

fn insert(id: &str, surrogate: u32, email: &str) -> PhysicalPlan {
    let body =
        nodedb_types::json_to_msgpack(&serde_json::json!({ "email": email })).expect("encode body");
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, USERS),
        document_id: id.to_owned(),
        value: body,
        if_absent: false,
        surrogate: Surrogate::new(surrogate),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

fn update(id: &str, value: UpdateValue) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::PointUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, USERS),
        document_id: id.to_owned(),
        surrogate: Some(Surrogate::new(3)),
        pk_bytes: id.as_bytes().to_vec(),
        updates: vec![("email".to_owned(), value)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        valid_time: Default::default(),
    })
}

/// The scheduler's lock request for the claims of `plans`, as write keys.
fn claim_locks(plans: &[PhysicalPlan]) -> BTreeMap<LockKey, LockMode> {
    let sets = unique_claim_sets(plans, paths).expect("claims");
    let tx_class = TxClass::new_single_vshard(
        nodedb_cluster::calvin::types::ReadWriteSet::new(Vec::new()),
        nodedb_cluster::calvin::types::ReadWriteSet::new(sets),
        Vec::new(),
        nodedb_types::TenantId::new(1),
        None,
        nodedb_cluster::calvin::types::VersionedReadSet::default(),
    )
    .expect("tx class");
    crate::control::cluster::calvin::scheduler::driver::helpers::expand_rw_set(
        &nodedb_cluster::calvin::types::SequencedTxn {
            epoch: 1,
            position: 0,
            tx_class: std::sync::Arc::new(tx_class),
            epoch_system_ms: 1_700_000_000_000,
            epoch_vshard_txn_count: 2,
            lock_owner: None,
            local_plans: None,
        },
        crate::control::cluster::calvin::scheduler::driver::helpers::LockSite::Everywhere,
    )
}

#[test]
fn an_insert_claims_its_unique_value_canonicalized() {
    let sets = unique_claim_sets(&[insert("a", 1, "A@x.io")], paths).expect("claims");
    assert_eq!(
        sets,
        vec![EngineKeySet::Unique {
            collection: USERS.to_owned(),
            index: "users_email".to_owned(),
            values: SortedVec::new(vec![b"s:a@x.io".to_vec()]),
        }]
    );
}

#[test]
fn two_inserts_of_one_unique_value_serialize() {
    let (first, second) = (TxnId::new(1, 0), TxnId::new(1, 1));
    let mut table = LockManager::new();
    assert_eq!(
        table
            .acquire(first, claim_locks(&[insert("a", 1, "a@x.io")]))
            .outcome,
        AcquireOutcome::Ready
    );
    assert_eq!(
        table
            .acquire(second, claim_locks(&[insert("b", 2, "A@X.IO")]))
            .outcome,
        AcquireOutcome::Blocked,
        "a second claim of one value waits for the first"
    );
    let third = TxnId::new(1, 2);
    assert_eq!(
        table
            .acquire(third, claim_locks(&[insert("c", 4, "c@x.io")]))
            .outcome,
        AcquireOutcome::Ready,
        "a claim of another value runs beside them"
    );
    assert_eq!(table.release(first), vec![second]);
}

#[test]
fn a_literal_update_claims_and_an_expression_update_locks_the_collection() {
    let literal = nodedb_types::json_to_msgpack(&serde_json::json!("New@x.io")).expect("lit");
    let sets = unique_claim_sets(&[update("a", UpdateValue::Literal(literal))], paths).expect("ok");
    assert_eq!(
        sets,
        vec![EngineKeySet::Unique {
            collection: USERS.to_owned(),
            index: "users_email".to_owned(),
            values: SortedVec::new(vec![b"s:new@x.io".to_vec()]),
        }]
    );

    let expr = UpdateValue::Expr(nodedb_query::expr::SqlExpr::Column("other".to_owned()));
    let sets = unique_claim_sets(&[update("a", expr)], paths).expect("ok");
    assert_eq!(
        sets,
        vec![EngineKeySet::Collection {
            collection: USERS.to_owned(),
            vshards: SortedVec::new(Vec::new()),
        }]
    );
}

#[test]
fn a_collection_without_unique_indexes_claims_nothing() {
    let plan = PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "plain"),
        document_id: "a".to_owned(),
        value: Vec::new(),
        if_absent: false,
        surrogate: Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    });
    assert!(unique_claim_sets(&[plan], paths).expect("ok").is_empty());
}
