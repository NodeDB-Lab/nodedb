use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::document::store::StorageKey;
use crate::types::hash_chain::ChainHead;
use crate::types::{DatabaseId, TenantId};
use nodedb_types::Surrogate;

#[test]
fn merge_abort_restores_chain_cache_inside_the_source_transaction() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _requests, _responses) = make_core_with_dir(directory.path());
    let prior = ChainHead {
        seq: 1,
        hash: "prior".into(),
    };
    let pending = ChainHead {
        seq: 2,
        hash: "pending".into(),
    };
    core.sparse
        .put_chain_head(0, 1, "ledger", &prior)
        .expect("prior head");
    let txn = core.sparse.begin_write().expect("source transaction");
    core.sparse
        .put_chain_head_in_txn(&txn, 0, 1, "ledger", &pending)
        .expect("pending head");
    let key = (DatabaseId::DEFAULT, TenantId::new(1), "ledger".to_owned());
    core.chain.heads.insert(key.clone(), pending.clone());
    let task = make_default_task();
    core.abort_merge_apply(MergeAbort {
        task: &task,
        database_id: 0,
        tid: 1,
        applied_keys: &[],
        undo_log: vec![UndoEntry::ChainHead {
            collection: "ledger".into(),
            prior: Some(prior.clone()),
        }],
        err: ErrorCode::Internal {
            detail: "declined statement".into(),
        },
    });
    assert_eq!(core.chain.heads.get(&key), Some(&prior));
    assert_eq!(
        core.sparse
            .get_chain_head_in_txn(&txn, 0, 1, "ledger")
            .expect("pending read"),
        Some(pending)
    );
    assert_eq!(
        core.sparse
            .get_chain_head(0, 1, "ledger")
            .expect("committed read"),
        Some(prior)
    );
    txn.abort().expect("abort source");
}

#[test]
fn merge_abort_invalidates_source_and_target_cache_identities() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _requests, _responses) = make_core_with_dir(directory.path());
    let key = StorageKey::for_surrogate(Surrogate::new(9));
    for collection in ["source", "target", "other"] {
        core.doc_cache.put(0, 1, collection, &key, 1, b"body");
    }
    let task = make_default_task();
    core.abort_merge_apply(MergeAbort {
        task: &task,
        database_id: 0,
        tid: 1,
        applied_keys: &[("source".into(), key), ("target".into(), key)],
        undo_log: Vec::new(),
        err: ErrorCode::Internal {
            detail: "declined statement".into(),
        },
    });
    assert!(core.doc_cache.get(0, 1, "source", &key).is_none());
    assert!(core.doc_cache.get(0, 1, "target", &key).is_none());
    assert_eq!(
        core.doc_cache.get(0, 1, "other", &key),
        Some(b"body".as_slice())
    );
}
