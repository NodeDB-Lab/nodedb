use nodedb_types::{StorageKey, Surrogate};

use crate::control::server::wal_dispatch::encode_vector_direct_delete_payload;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::vector_direct_test_rows::{
    COLLECTION, FIELD, TID, has_node, has_sidecar, seed,
};
use crate::types::DatabaseId;

/// A crash after the sidecar delete was durable leaves the restored node
/// with no sidecar. Replay of the delete record still removes the node.
#[test]
fn replay_removes_a_node_whose_sidecar_delete_was_durable() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let row = Surrogate::new(7);
    seed(&mut core, row);
    let db = DatabaseId::DEFAULT.as_u64();
    core.sparse
        .delete(
            db,
            TID,
            COLLECTION,
            &StorageKey::for_surrogate(row),
            core.bitemporal_ordinal(),
        )
        .expect("durable sidecar delete");
    assert!(has_node(&core, row) && !has_sidecar(&core, row));

    let payload = encode_vector_direct_delete_payload(COLLECTION, FIELD, &[row]).expect("encode");
    let applied =
        core.replay_direct_delete(&payload, TID, db, 100, &nodedb_wal::TombstoneSet::new());
    assert!(applied, "the replayed delete applies");
    assert!(!has_node(&core, row), "replay removes the node");
}
