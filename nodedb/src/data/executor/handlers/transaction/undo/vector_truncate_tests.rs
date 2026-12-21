use std::collections::HashMap;

use super::*;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::types::{DatabaseId, TenantId};
use nodedb_types::{Surrogate, Value};

const TID: u64 = 1;

/// A rolled-back truncate removes the tombstone it appended to each
/// sidecar row: the row reads as before at every system time.
#[test]
fn a_rolled_back_truncate_removes_its_sidecar_tombstones() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key: VectorIndexKey = (DatabaseId::DEFAULT, TenantId::new(TID), "docs:".into());
    let row = StorageKey::for_surrogate(Surrogate::new(5));
    let body = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([(
        "tag".to_string(),
        Value::String("a".into()),
    )])))
    .expect("encode sidecar");
    core.sparse
        .put(0, TID, "docs", &row, &body, 100)
        .expect("seed sidecar");

    let undo = core
        .detach_vector_collection_for_truncate(&key, TID, "docs")
        .expect("detach");
    let UndoEntry::VectorTruncate(undo) = undo else {
        panic!("a truncate captures a VectorTruncate undo");
    };
    assert_eq!(undo.sidecars.len(), 1);
    core.sparse
        .delete(0, TID, "docs", &row, 200)
        .expect("truncate the sidecar");
    core.apply_undo_vector_truncate(0, *undo)
        .expect("undo truncate");

    assert_eq!(core.sparse.get(0, TID, "docs", &row).unwrap(), Some(body));
    assert_eq!(
        core.sparse
            .versioned_latest_sys_from(0, TID, "docs", &row)
            .unwrap(),
        Some(100),
        "the rolled-back tombstone leaves no history"
    );
}
