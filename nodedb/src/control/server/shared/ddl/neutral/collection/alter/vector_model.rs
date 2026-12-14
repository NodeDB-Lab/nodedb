// SPDX-License-Identifier: BUSL-1.1

//! Embedding-model row upkeep for the column-shape `ALTER COLLECTION` handlers.
//!
//! `_system.vector_model_metadata` keys a row by
//! `(database_id, tenant_id, collection, column)`, so a column name change or
//! removal strands the row under the name the column no longer has. A stranded
//! row is invisible to every reader and is inherited whole — model, dimensions,
//! `strict_dimensions` — by the next column that takes the name.
//!
//! Each helper reads the row first and proposes nothing when the column carries
//! none, so a plain non-vector column never puts an entry through the metadata
//! raft group.

use crate::control::catalog_entry::CatalogEntry;
use nodedb_types::DatabaseId;

use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;

/// The entry that drops `column`'s embedding-model row, when it has one.
pub(super) fn vector_model_drop_entries(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
    column: &str,
) -> Result<Vec<CatalogEntry>, DdlError> {
    let db = database_id.as_u64();
    if !model_row_exists(state, db, tenant_id, collection, column)? {
        return Ok(Vec::new());
    }
    Ok(vec![delete_entry(db, tenant_id, collection, column)])
}

/// The entries that re-key `old_column`'s embedding-model row onto
/// `new_column`. None when the column has no row.
pub(super) fn vector_model_move_entries(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    collection: &str,
    old_column: &str,
    new_column: &str,
) -> Result<Vec<CatalogEntry>, DdlError> {
    let db = database_id.as_u64();
    let Some(mut entry) = state
        .credentials
        .catalog()
        .get_vector_model(db, tenant_id, collection, old_column)
        .map_err(|e| DdlError::from_error_in_context("read vector model", &e))?
    else {
        return Ok(Vec::new());
    };

    entry.column = new_column.to_string();
    Ok(vec![
        CatalogEntry::PutVectorModel(Box::new(entry)),
        delete_entry(db, tenant_id, collection, old_column),
    ])
}

fn delete_entry(database_id: u64, tenant_id: u64, collection: &str, column: &str) -> CatalogEntry {
    CatalogEntry::DeleteVectorModel {
        database_id,
        tenant_id,
        collection: collection.to_string(),
        column: column.to_string(),
    }
}

fn model_row_exists(
    state: &SharedState,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    column: &str,
) -> Result<bool, DdlError> {
    state
        .credentials
        .catalog()
        .get_vector_model(database_id, tenant_id, collection, column)
        .map(|row| row.is_some())
        .map_err(|e| DdlError::from_error_in_context("read vector model", &e))
}

#[cfg(test)]
mod tests {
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
}
