// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::{CloneOrigin, CloneStatus, CollectionType, DatabaseId, Lsn};

use super::*;
use crate::control::security::predicate::{CompareOp, PolicyMode, PredicateValue, RlsPredicate};
use crate::control::security::rls::types::{PolicyType, RlsPolicy};

fn put_collection(state: &SharedState, coll: &StoredCollection) {
    crate::control::catalog_entry::apply::collection::put(coll, state.credentials.catalog())
        .unwrap();
}

/// An RLS refusal on one cloned collection must not abort the sweep before
/// sibling non-RLS collections materialize, while `force_materialize` still
/// surfaces the first refusal after completing sibling progress.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rls_refusal_does_not_block_sibling_collection_materialization() {
    let cluster = crate::control::cluster::test_one_node::boot().await;
    let state = &cluster.state;
    let catalog = state.credentials.catalog();

    let source_db = DatabaseId::new(1024);
    let clone_db = DatabaseId::new(1025);

    for name in ["a_rls", "b_plain"] {
        let mut src = StoredCollection::stamped_for_test(1, name, "admin");
        src.database_id = source_db;
        src.collection_type = CollectionType::document();
        put_collection(state, &src);

        let mut dst = StoredCollection::stamped_for_test(1, name, "admin");
        dst.database_id = clone_db;
        dst.collection_type = CollectionType::document();
        dst.clone_status = CloneStatus::Shadowed;
        dst.cloned_from = Some(CloneOrigin {
            source_database: source_db,
            source_collection: name.into(),
            as_of_lsn: Lsn::new(1),
            clone_created_at: Lsn::new(2),
            kv_surrogate_ceiling: None,
        });
        put_collection(state, &dst);
    }

    // Add a read RLS policy on source `a_rls` so `a_rls` is refused, while
    // `b_plain` has no policy and must still materialize.
    let src_qualified =
        crate::control::planner::sql_plan_convert::convert::db_qualified(source_db, "a_rls");
    state
        .rls
        .create_policy(RlsPolicy {
            name: "rls_a".into(),
            collection: src_qualified.clone(),
            display_collection: "a_rls".into(),
            tenant_id: 1,
            policy_type: PolicyType::Read,
            compiled_predicate: Some(RlsPredicate::Compare {
                field: "owner".into(),
                op: CompareOp::Eq,
                value: PredicateValue::AuthRef("id".into()),
            }),
            mode: PolicyMode::Permissive,
            on_deny: Default::default(),
            enabled: true,
            created_by: "admin".into(),
            created_at: 0,
        })
        .unwrap();

    let cancel = AtomicBool::new(false);
    let outcome = materialize_database(MaterializeParams {
        db_id: clone_db,
        state,
        catalog,
        cancel: &cancel,
        handle: None,
        estimated_secs: 0.0,
    })
    .await
    .expect("materialize_database returns Incomplete instead of aborting early");
    assert!(
        matches!(
            outcome,
            MaterializeOutcome::Incomplete {
                collections_remaining: 1
            }
        ),
        "expected Incomplete(1), got {outcome:?}"
    );

    // Sibling `b_plain` must now be Materialized; `a_rls` remains Shadowed.
    let b_after = catalog
        .get_collection(clone_db, 1, "b_plain")
        .unwrap()
        .unwrap();
    assert_eq!(b_after.clone_status, CloneStatus::Materialized);
    let a_after = catalog
        .get_collection(clone_db, 1, "a_rls")
        .unwrap()
        .unwrap();
    assert_eq!(a_after.clone_status, CloneStatus::Shadowed);

    // `force_materialize` surfaces the recorded RLS refusal as `BadRequest`.
    let err = force_materialize(clone_db, state, catalog, None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, crate::Error::BadRequest { .. }),
        "expected BadRequest refusal, got {err:?}"
    );

    cluster.shutdown().await;
}
