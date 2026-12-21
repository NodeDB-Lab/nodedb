use nodedb_types::{DatabaseId, Surrogate};

use super::super::test_support::open_core_at;
use crate::engine::vector::collection::VectorCollection;
use crate::engine::vector::hnsw::HnswParams;
use crate::types::{Lsn, TenantId};

fn collection_key() -> (DatabaseId, TenantId, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(7),
        "docs:emb".to_string(),
    )
}

fn collection_with_one_vector() -> VectorCollection {
    let mut coll = VectorCollection::new(4, HnswParams::default());
    coll.insert_with_surrogate(vec![0.1, 0.2, 0.3, 0.4], Surrogate::new(1))
        .unwrap();
    coll
}

/// The resurrection guard. A collection checkpointed at generation N and
/// then EMPTIED by deletes must not come back at boot: the deletes are
/// acknowledged and the checkpoint still reports its floor, so the WAL
/// records that would have re-deleted the vectors can be gone. Each cycle
/// therefore writes a new generation that omits the empty collection.
#[test]
fn emptied_collection_does_not_resurrect_the_previous_generation() {
    let dir = tempfile::tempdir().expect("tempdir");

    let mut core = open_core_at(dir.path());
    core.vector_collections
        .insert(collection_key(), collection_with_one_vector());
    core.checkpoint_vector_indexes()
        .expect("first flush must publish");

    // Every vector is deleted, leaving the collection present but empty —
    // exactly the state a DELETE of the last row produces.
    let coll = core
        .vector_collections
        .get_mut(&collection_key())
        .expect("collection is registered");
    coll.delete_by_surrogate(Surrogate::new(1));
    assert!(coll.is_empty(), "the only vector was deleted");

    core.checkpoint_vector_indexes()
        .expect("second flush must publish");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect("load must succeed");
    assert!(
        restored
            .vector_collections
            .get(&collection_key())
            .is_none_or(|c| c.is_empty()),
        "an emptied collection must not restore the previous generation's vectors"
    );
}

/// A collection dropped from the map entirely between two cycles must not
/// restore either: the new generation names no file for it, and the old
/// generation stops being reachable the moment the manifest swings.
#[test]
fn dropped_collection_does_not_survive_the_next_cycle() {
    let dir = tempfile::tempdir().expect("tempdir");

    let mut core = open_core_at(dir.path());
    core.vector_collections
        .insert(collection_key(), collection_with_one_vector());
    core.checkpoint_vector_indexes()
        .expect("first flush must publish");

    core.vector_collections.remove(&collection_key());
    core.checkpoint_vector_indexes()
        .expect("second flush must publish");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect("load must succeed");
    assert!(
        restored.vector_collections.is_empty(),
        "a collection absent from the published generation must not restore"
    );
}

/// The ordinary round-trip: a published generation restores every index it
/// names, and the LSN it was stamped with comes back as this engine's
/// last-known durable point.
#[test]
fn published_generation_restores_its_indexes_and_lsn() {
    let dir = tempfile::tempdir().expect("tempdir");

    let mut core = open_core_at(dir.path());
    core.vector_collections
        .insert(collection_key(), collection_with_one_vector());
    core.advance_watermark(Lsn::new(4_242));
    core.floors
        .applied_prefix
        .observe_outcome_floor(Lsn::new(4_242));
    let outcome = core
        .checkpoint_vector_indexes()
        .expect("flush must publish");
    assert_eq!(outcome.files_written, 1);
    assert_eq!(outcome.durable_lsn, Lsn::new(4_242));
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect("load must succeed");
    assert_eq!(
        restored
            .vector_collections
            .get(&collection_key())
            .map(|c| c.len()),
        Some(1),
        "the published index must restore under its own key"
    );
    assert_eq!(
        restored.floors.vector_durable_lsn,
        Lsn::new(4_242),
        "the restored durable LSN is what a failed flush clamps to"
    );
}

/// A restart keeps multi-vector membership. The one-vector document
/// matters most: without its membership it restores as a single-vector
/// row, and `MultiVectorDelete` then leaves it behind.
#[test]
fn multi_vector_documents_survive_checkpoint_and_restart() {
    use crate::bridge::envelope::{PhysicalPlan, Status};
    use crate::data::executor::core_loop::CoreLoop;
    use nodedb_physical::physical_plan::MetaOp;

    let dir = tempfile::tempdir().expect("tempdir");
    let one_vector = Surrogate::new(9);
    let two_vector = Surrogate::new(5);

    let mut core = open_core_at(dir.path());
    let mut coll = collection_with_one_vector();
    let one: [&[f32]; 1] = [&[0.5, 0.5, 0.5, 0.5]];
    coll.insert_multi_vector(&one, one_vector).unwrap();
    let two: [&[f32]; 2] = [&[0.9, 0.1, 0.0, 0.0], &[0.0, 0.1, 0.9, 0.0]];
    coll.insert_multi_vector(&two, two_vector).unwrap();
    core.vector_collections.insert(collection_key(), coll);
    core.checkpoint_vector_indexes()
        .expect("flush must publish");
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect("load must succeed");
    let live = |core: &CoreLoop| {
        core.vector_collections
            .get(&collection_key())
            .map(|c| c.live_count())
    };
    assert_eq!(
        restored
            .vector_collections
            .get(&collection_key())
            .map(|c| c.multi_vector_documents()),
        Some(vec![two_vector, one_vector]),
        "both multi-vector documents restore as multi-vector documents"
    );
    assert_eq!(live(&restored), Some(4));

    let task = CoreLoop::replay_vector_task(
        TenantId::new(7),
        DatabaseId::DEFAULT,
        nodedb_types::CollectionKey::from_bare(DatabaseId::DEFAULT, "docs").vshard(),
        PhysicalPlan::Meta(MetaOp::WalAppend {
            payload: Vec::new(),
        }),
        None,
    );
    let response = restored.execute_multi_vector_delete(&task, 7, "docs", "emb", one_vector);
    assert_eq!(response.status, Status::Ok);
    assert_eq!(
        live(&restored),
        Some(3),
        "the delete removes the one-vector document"
    );
    let response = restored.execute_multi_vector_delete(&task, 7, "docs", "emb", two_vector);
    assert_eq!(response.status, Status::Ok);
    assert_eq!(
        live(&restored),
        Some(1),
        "the delete removes both vectors and keeps the single-vector row"
    );
}

/// A 255-byte collection with a 200-byte field index checkpoints under a
/// short file name and restores under its full key.
#[test]
fn long_collection_and_field_names_checkpoint_and_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(7),
        format!("{}:{}", "c".repeat(255), "f".repeat(200)),
    );

    let mut core = open_core_at(dir.path());
    core.vector_collections
        .insert(key.clone(), collection_with_one_vector());
    let outcome = core
        .checkpoint_vector_indexes()
        .expect("a long-named index must publish");
    assert_eq!(outcome.files_written, 1);
    drop(core);

    let mut restored = open_core_at(dir.path());
    restored
        .load_vector_checkpoints()
        .expect("load must succeed");
    assert_eq!(
        restored.vector_collections.get(&key).map(|c| c.len()),
        Some(1)
    );
}
