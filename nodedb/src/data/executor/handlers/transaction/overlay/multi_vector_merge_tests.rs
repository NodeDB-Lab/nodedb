use nodedb_types::RowIdentity;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;

const TID: u64 = 1;
const COLL: &str = "docs";

fn coll_key() -> (DatabaseId, TenantId, String) {
    (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string())
}

/// A staged delete hides its row's document. A staged put hides it only
/// over a stored row. A staged truncate hides every document.
#[test]
fn staged_row_writes_hide_the_documents_they_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let stored = Surrogate::new(2);
    core.sparse
        .put(
            DatabaseId::DEFAULT.as_u64(),
            TID,
            COLL,
            &StorageKey::for_surrogate(stored),
            &crate::data::executor::doc_format::encode_to_msgpack(&serde_json::json!({"a": 1})),
            1,
        )
        .expect("store the row");
    let txn = TxnId::new(7);
    let overlay = core.txn_overlay_mut(txn);
    let deleted = Surrogate::new(1);
    let fresh = Surrogate::new(3);
    overlay
        .insert_tombstone(
            coll_key(),
            deleted.as_u32(),
            &RowIdentity::for_surrogate(deleted),
        )
        .expect("stage");
    overlay
        .insert_put(
            coll_key(),
            stored.as_u32(),
            &RowIdentity::for_surrogate(stored),
            Vec::new(),
        )
        .expect("stage");
    overlay
        .insert_put(
            coll_key(),
            fresh.as_u32(),
            &RowIdentity::for_surrogate(fresh),
            Vec::new(),
        )
        .expect("stage");

    let hides = core
        .staged_multi_vector_hides(txn, DatabaseId::DEFAULT, TenantId::new(TID), COLL)
        .expect("hides");
    assert!(!hides.keeps(deleted), "a staged delete hides");
    assert!(!hides.keeps(stored), "a staged put over a stored row hides");
    assert!(hides.keeps(fresh), "a staged put of a new row ends nothing");

    if let Some(overlay) = core.txn_overlays.get_mut(&txn) {
        overlay.mark_truncated(coll_key()).expect("stage");
    }
    let hides = core
        .staged_multi_vector_hides(txn, DatabaseId::DEFAULT, TenantId::new(TID), COLL)
        .expect("hides");
    assert!(
        !hides.keeps(fresh),
        "a staged truncate hides every document"
    );
}
