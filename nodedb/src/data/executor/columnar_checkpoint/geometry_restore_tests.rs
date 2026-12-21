use nodedb_columnar::MutationEngine;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::handlers::columnar_row_key::columnar_spatial_doc_id;
use crate::types::{DatabaseId, TenantId};

type EngineKey = (DatabaseId, TenantId, String);

fn key() -> EngineKey {
    (DatabaseId::DEFAULT, TenantId::new(1), "geo".to_string())
}

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .expect("valid")
}

/// An engine whose one row lives only in a flushed segment, encoded as
/// the flush path encodes it. Returns the engine and the segment bytes.
fn flushed_engine(core: &CoreLoop) -> (MutationEngine, Vec<u8>) {
    let key = key();
    let mut engine = MutationEngine::new(key.2.clone(), schema());
    engine
        .insert(
            &[
                Value::String("a".into()),
                Value::String(r#"{"type":"Point","coordinates":[1.0,2.0]}"#.into()),
            ],
            1,
        )
        .expect("insert");
    let segment_id = engine.next_segment_id();
    let (seg_schema, columns, row_count) = engine.memtable_mut().drain_optimized();
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Columnar,
    );
    let blob = nodedb_columnar::SegmentWriter::new(nodedb_columnar::writer::PROFILE_PLAIN, memory)
        .write_segment(&seg_schema, &columns, row_count, None)
        .expect("write_segment");
    engine
        .on_memtable_flushed(segment_id)
        .expect("on_memtable_flushed");
    (engine, blob)
}

#[test]
fn a_readable_segment_rebuilds_its_geometry_rows() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (engine, blob) = flushed_engine(&core);
    let indexed = core
        .restore_columnar_geometry_indexes(&key(), &engine, &[blob])
        .expect("restore");
    assert_eq!(indexed, 1);
}

#[test]
fn an_unopenable_segment_refuses_the_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (engine, _blob) = flushed_engine(&core);
    let result = core.restore_columnar_geometry_indexes(&key(), &engine, &[Vec::new()]);
    assert!(
        matches!(result, Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("segment 1 of 'geo'")),
        "{result:?}"
    );
}

/// A segment that opens and decodes, but whose geometry cell is not
/// UTF-8 text. Skipping it would leave the row out of the R-tree while
/// a full scan still sees the segment, so the restore is refused.
#[test]
fn a_corrupt_segment_cell_refuses_the_restore() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = key();
    let columns = vec![
        nodedb_columnar::memtable::ColumnData::String {
            data: b"a".to_vec(),
            offsets: vec![0, 1],
            valid: None,
        },
        nodedb_columnar::memtable::ColumnData::Geometry {
            data: vec![0xFF, 0xFE],
            offsets: vec![0, 2],
            valid: Some(vec![true]),
        },
    ];
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Columnar,
    );
    let blob = nodedb_columnar::SegmentWriter::new(nodedb_columnar::writer::PROFILE_PLAIN, memory)
        .write_segment(&schema(), &columns, 1, None)
        .expect("write_segment");
    let engine = MutationEngine::new(key.2.clone(), schema());

    let result = core.restore_columnar_geometry_indexes(&key, &engine, &[blob]);
    assert!(
        matches!(result, Err(crate::Error::SegmentCorrupted { ref detail }) if detail.contains("segment 1 of 'geo'")),
        "{result:?}"
    );
}

#[test]
fn a_non_text_key_rebuilds_its_geometry_entry() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::nullable("loc", ColumnType::Geometry),
    ])
    .expect("valid");
    let mut engine = MutationEngine::new(key().2.clone(), schema);
    let row = vec![
        Value::Integer(12),
        Value::String(r#"{"type":"Point","coordinates":[1.0,2.0]}"#.into()),
    ];
    engine.insert(&row, 1).expect("insert");
    let pk = engine.encode_pk_from_row(&row).expect("row key");

    core.restore_columnar_geometry_indexes(&key(), &engine, &[])
        .expect("restore");

    let held: Vec<&String> = core.spatial_doc_map.values().collect();
    assert_eq!(held, vec![&columnar_spatial_doc_id(&pk)]);
}

/// A sync client's geometry is a sparse document. The columnar rows do not
/// hold it, so the rebuild keeps its entry. An entry whose document is gone
/// is dropped.
#[test]
fn a_sparse_documents_entry_survives_the_rebuild() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (engine, blob) = flushed_engine(&core);
    let (db, tenant, collection) = key();
    let held = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(10));
    let gone = nodedb_types::StorageKey::for_surrogate(nodedb_types::Surrogate::new(11));
    let body = nodedb_types::json_to_msgpack(&serde_json::json!({"id": "x"})).expect("encode");
    core.sparse
        .put(
            db.as_u64(),
            tenant.as_u64(),
            &collection,
            &held,
            &body,
            core.bitemporal_ordinal(),
        )
        .expect("sparse put");
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        db,
        tenant,
        nodedb_mem::EngineId::Spatial,
    );
    let mut tree =
        crate::engine::spatial::RTree::new(memory, crate::engine::spatial::TreeSrid::WGS84);
    for (entry_id, doc) in [(1, &held), (2, &gone)] {
        tree.insert(crate::engine::spatial::RTreeEntry {
            id: entry_id,
            bbox: nodedb_types::BoundingBox::new(3.0, 3.0, 3.0, 3.0),
        });
        core.spatial_doc_map.insert(
            (db, tenant, collection.clone(), "loc".to_string(), entry_id),
            doc.to_string(),
        );
    }
    core.spatial_indexes
        .insert((db, tenant, collection, "loc".to_string()), tree);

    core.restore_columnar_geometry_indexes(&key(), &engine, &[blob])
        .expect("restore");

    let pk = nodedb_columnar::pk_index::encode_pk(&Value::String("a".into()));
    let mut expected = vec![held.to_string(), columnar_spatial_doc_id(&pk)];
    expected.sort();
    let mut kept: Vec<String> = core.spatial_doc_map.values().cloned().collect();
    kept.sort();
    assert_eq!(kept, expected);
}

/// An index whose SRID is fixed keeps it through the rebuild, though the
/// spatial checkpoint holds no entry for it. A restored row in another SRID
/// refuses the restore.
#[test]
fn a_fixed_srid_survives_the_rebuild() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let (engine, blob) = flushed_engine(&core);
    let (db, tenant, collection) = key();
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        db,
        tenant,
        nodedb_mem::EngineId::Spatial,
    );
    let srid = nodedb_types::geometry::Srid::new(3857).expect("srid");
    let tree_srid = crate::engine::spatial::TreeSrid::resolve(srid, &core.crs_context())
        .expect("a defined SRID");
    let mut tree = crate::engine::spatial::RTree::new(memory, tree_srid);
    tree.fix_srid();
    core.spatial_indexes
        .insert((db, tenant, collection, "loc".to_string()), tree);

    let result = core.restore_columnar_geometry_indexes(&key(), &engine, &[blob]);

    assert!(
        matches!(result, Err(crate::Error::MixedSrid { .. })),
        "{result:?}"
    );
}

#[test]
fn failed_geometry_rebuild_preserves_prior_spatial_maps() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let key = key();
    let idx_key = (key.0, key.1, key.2.clone(), "loc".to_string());
    let doc_key = (key.0, key.1, key.2.clone(), "loc".to_string(), 99);
    let memory = nodedb_mem::ScopedMemory::new(
        core.governor.clone(),
        key.0,
        key.1,
        nodedb_mem::EngineId::Spatial,
    );
    core.spatial_indexes.insert(
        idx_key.clone(),
        crate::engine::spatial::RTree::new(memory, crate::engine::spatial::TreeSrid::WGS84),
    );
    core.spatial_doc_map.insert(doc_key.clone(), "prior".into());

    let mut engine = MutationEngine::new(key.2.clone(), schema());
    engine
        .insert(
            &[
                Value::String("a".into()),
                Value::String(r#"{"type":"Point","coordinates":[1.0,2.0]}"#.into()),
            ],
            1,
        )
        .expect("insert");
    engine
        .insert(
            &[
                Value::String("b".into()),
                Value::String("SRID=3857;POINT(1 2)".into()),
            ],
            2,
        )
        .expect("insert");

    let result = core.restore_columnar_geometry_indexes(&key, &engine, &[]);
    assert!(result.is_err());
    assert!(core.spatial_indexes.contains_key(&idx_key));
    assert_eq!(
        core.spatial_doc_map.get(&doc_key).map(String::as_str),
        Some("prior")
    );
}
