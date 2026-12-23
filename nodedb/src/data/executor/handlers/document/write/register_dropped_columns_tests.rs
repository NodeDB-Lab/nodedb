// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{EnforcementOptions, StorageMode, TextFieldSet};
use nodedb_types::columnar::{ColumnDef, ColumnType, DroppedColumn, StrictSchema};

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::document::write::RegisterDocumentCollectionParams;
use crate::engine::spatial::{RTree, RTreeEntry, TreeSrid};

const TID: u64 = 1;
const COLLECTION: &str = "places";

fn index_key() -> (DatabaseId, TenantId, String, String) {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
        "loc".to_string(),
    )
}

/// The strict schema `places(id)`, with `loc` dropped, or with `loc` current
/// when `re_added`.
fn schema(re_added: bool) -> StrictSchema {
    let loc = ColumnDef::nullable("loc", ColumnType::Geometry);
    let mut columns = vec![ColumnDef::required("id", ColumnType::String).with_primary_key()];
    if re_added {
        columns.push(loc.clone());
    }
    StrictSchema {
        columns,
        version: 2,
        dropped_columns: vec![DroppedColumn {
            def: loc,
            position: 1,
            dropped_at_version: 2,
        }],
        bitemporal: false,
    }
}

fn register(core: &mut CoreLoop, schema: StrictSchema) -> Status {
    let task = make_default_task();
    core.execute_register_document_collection(
        &task,
        RegisterDocumentCollectionParams {
            tid: TID,
            collection: COLLECTION,
            indexes: &[],
            crdt_enabled: false,
            storage_mode: &StorageMode::Strict { schema },
            enforcement: &EnforcementOptions::default(),
            bitemporal: false,
            conflict_policy: None,
            timeseries: None,
            vector_primary: None,
            vector_fields: &[],
            declared_columns: &[],
            declared_key: None,
            text_fields: &TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::new(1, 0),
            digest: 0,
            added_columns: &[],
            pending: None,
        },
    )
    .status
}

/// One index on `loc` with a fixed SRID and one entry.
fn seed_index(core: &mut CoreLoop) {
    let (db, tid, collection, field) = index_key();
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        db,
        tid,
        nodedb_mem::EngineId::Spatial,
    );
    let mut tree = RTree::new(memory, TreeSrid::WGS84);
    tree.insert(RTreeEntry {
        id: 1,
        bbox: nodedb_types::BoundingBox::new(1.0, 1.0, 1.0, 1.0),
    });
    core.spatial_indexes.insert(index_key(), tree);
    core.spatial_doc_map
        .insert((db, tid, collection, field, 1), "d1".to_string());
}

#[test]
fn a_dropped_column_frees_its_index_and_checkpoint() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_index(&mut core);
    core.checkpoint_spatial_indexes().expect("checkpoint");

    assert_eq!(register(&mut core, schema(false)), Status::Ok);

    assert!(!core.spatial_indexes.contains_key(&index_key()));
    assert!(core.spatial_doc_map.is_empty());
    core.load_spatial_checkpoints().expect("load");
    assert!(
        !core.spatial_indexes.contains_key(&index_key()),
        "the checkpoint files of the dropped column must be gone"
    );
}

#[test]
fn a_current_column_of_a_dropped_name_keeps_its_index() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed_index(&mut core);

    assert_eq!(register(&mut core, schema(true)), Status::Ok);

    assert!(core.spatial_indexes.contains_key(&index_key()));
}
