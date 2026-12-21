use super::MaintainedSetFate;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::engine::sparse::btree::MaintainedIndexSet;
use crate::engine::sparse::btree_versioned::VersionedIndexEntry;
use nodedb_types::{StorageKey, Surrogate};

const COLLECTION: &str = "cleared";

#[test]
fn a_forget_clear_leaves_no_set_row_and_no_versioned_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _requests, _responses) = make_core_with_dir(dir.path());
    let mut set = MaintainedIndexSet::empty(0, 1, COLLECTION);
    set.top_level = true;
    let doc_id = StorageKey::for_surrogate(Surrogate::new(1));
    let txn = core.sparse.begin_write().expect("txn");
    core.sparse
        .put_maintained_indexes_in_txn(&txn, &set)
        .expect("put set");
    core.sparse
        .versioned_index_put_in_txn(
            &txn,
            VersionedIndexEntry {
                database_id: 0,
                tenant: 1,
                coll: COLLECTION,
                field: "$.city",
                value: "oslo",
                doc_id: &doc_id,
                sys_from: 1,
            },
        )
        .expect("put entry");
    txn.commit().expect("commit");
    core.maintained_indexes.install(&set).expect("mirror");

    let (_, index_removed) = core
        .clear_versioned_sparse(0, 1, COLLECTION, MaintainedSetFate::Forget)
        .expect("clear");
    assert_eq!(index_removed, 1);
    assert!(
        core.sparse
            .load_maintained_indexes()
            .expect("sets")
            .is_empty()
    );
    assert!(
        core.sparse
            .scan_versioned_indexes_for_tenant(0, 1)
            .expect("entries")
            .is_empty()
    );
    assert!(!core.maintained_indexes.maintains_any(0, 1, COLLECTION));
}
