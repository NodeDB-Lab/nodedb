use std::sync::Arc;

use nodedb_types::{VectorModelEntry, VectorModelMetadata};

use super::*;
use crate::bridge::dispatch::Dispatcher;
use crate::wal::WalManager;

const TENANT: u64 = 4;
const COLLECTION: &str = "chunks";

fn test_state(name: &str) -> (tempfile::TempDir, Arc<SharedState>) {
    let dir = tempfile::tempdir().expect("create test directory");
    let wal =
        Arc::new(WalManager::open_for_testing(&dir.path().join(name)).expect("open test WAL"));
    let (dispatcher, _data_sides) = Dispatcher::new(1, 64);
    let state = SharedState::new(dispatcher, wal).expect("construct shared state");
    crate::bootstrap::state_wiring::install_gateway(&state).expect("install gateway");
    (dir, state)
}

fn model(column: &str) -> VectorModelEntry {
    VectorModelEntry {
        database_id: DatabaseId::DEFAULT.as_u64(),
        tenant_id: TENANT,
        collection: COLLECTION.to_string(),
        column: column.to_string(),
        metadata: VectorModelMetadata {
            model: "all-MiniLM-L6-v2".to_string(),
            dimensions: 384,
            created_at: "2026-01-01".to_string(),
            strict_dimensions: true,
        },
    }
}

#[tokio::test]
async fn a_rename_moves_the_model_row_in_one_batch() {
    let (_dir, state) = test_state("vector-model-move.wal");
    state
        .credentials
        .catalog()
        .put_vector_model(&model("embedding"))
        .expect("seed");

    let entries = vector_model_move_entries(
        &state,
        DatabaseId::DEFAULT,
        TENANT,
        COLLECTION,
        "embedding",
        "vector",
    )
    .expect("build the move");

    assert!(matches!(
        entries.as_slice(),
        [
            CatalogEntry::PutVectorModel(moved),
            CatalogEntry::DeleteVectorModel { column, .. },
        ] if moved.column == "vector" && moved.metadata.dimensions == 384 && column == "embedding"
    ));
}

#[tokio::test]
async fn a_column_without_a_model_row_builds_no_entry() {
    let (_dir, state) = test_state("vector-model-absent.wal");
    let moved = vector_model_move_entries(
        &state,
        DatabaseId::DEFAULT,
        TENANT,
        COLLECTION,
        "quantity",
        "amount",
    )
    .expect("no row to move");
    let dropped =
        vector_model_drop_entries(&state, DatabaseId::DEFAULT, TENANT, COLLECTION, "quantity")
            .expect("no row to drop");
    assert!(moved.is_empty() && dropped.is_empty());
}
