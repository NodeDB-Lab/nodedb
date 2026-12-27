// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::document::UpdateValue;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, ColumnarOp};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, TenantId, Value};

use crate::bridge::envelope::{Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::make_core_with_dir;
use crate::data::executor::task::ExecutionTask;
use crate::types::VShardId;

use super::ColumnarInsertParams;

const COLLECTION: &str = "geometry_rows";

fn task() -> ExecutionTask {
    CoreLoop::replay_task(
        TenantId::new(1),
        DatabaseId::DEFAULT,
        VShardId::new(0),
        crate::bridge::envelope::PhysicalPlan::Columnar(ColumnarOp::Truncate {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            restart_identity: false,
            system_from: None,
            erase_history: false,
            provenance: None,
        }),
        None,
    )
}

fn schema() -> ColumnarSchema {
    ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::nullable("geom", ColumnType::Geometry),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("schema")
}

fn row(id: &str, geometry: &str) -> Value {
    Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::String(id.to_string())),
        ("geom".to_string(), Value::String(geometry.to_string())),
        ("v".to_string(), Value::Integer(1)),
    ]))
}

fn insert(
    core: &mut CoreLoop,
    rows: Vec<Value>,
    intent: ColumnarInsertIntent,
    updates: &[(String, UpdateValue)],
    stamp: i64,
) -> Response {
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
    let schema_bytes = zerompk::to_msgpack_vec(&schema()).expect("schema bytes");
    core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent,
            on_conflict_updates: updates,
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: Some(stamp),
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: None,
        },
    )
}

fn tree(core: &CoreLoop) -> &crate::engine::spatial::RTree {
    core.spatial_indexes
        .get(&(
            DatabaseId::DEFAULT,
            TenantId::new(1),
            COLLECTION.to_string(),
            "geom".to_string(),
        ))
        .expect("geometry tree")
}

#[test]
fn a_skipped_row_leaves_geometry_and_srid_unchanged() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let first = insert(
        &mut core,
        vec![row("a", "POINT (1 2)")],
        ColumnarInsertIntent::Insert,
        &[],
        10,
    );
    assert_eq!(first.status, Status::Ok, "{:?}", first.error_code);
    let before = tree(&core).history_rows();
    let skipped = insert(
        &mut core,
        vec![row("a", "SRID=3857;POINT (3 4)")],
        ColumnarInsertIntent::InsertIfAbsent,
        &[],
        20,
    );
    assert_eq!(skipped.status, Status::Ok, "{:?}", skipped.error_code);
    assert_eq!(tree(&core).history_rows(), before);
    assert_eq!(tree(&core).entries().len(), 1);
    assert_eq!(tree(&core).entries()[0].bbox.min_lng, 1.0);
    assert_eq!(tree(&core).srid(), nodedb_types::geometry::Srid::WGS84);
}

#[test]
fn repeated_skip_keys_admit_only_the_first_geometry() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let response = insert(
        &mut core,
        vec![row("a", "POINT (1 2)"), row("a", "SRID=3857;POINT (3 4)")],
        ColumnarInsertIntent::InsertIfAbsent,
        &[],
        10,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(tree(&core).entries().len(), 1);
    assert_eq!(tree(&core).entries()[0].bbox.min_lng, 1.0);
    assert!(tree(&core).history_rows().ended.is_empty());
}

#[test]
fn conflict_indexing_uses_the_merged_postimage() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let first = insert(
        &mut core,
        vec![row("a", "POINT (1 2)")],
        ColumnarInsertIntent::Insert,
        &[],
        10,
    );
    assert_eq!(first.status, Status::Ok, "{:?}", first.error_code);
    let updates = vec![(
        "v".to_string(),
        UpdateValue::Literal(nodedb_types::value_to_msgpack(&Value::Integer(2)).expect("literal")),
    )];
    let response = insert(
        &mut core,
        vec![row("a", "SRID=3857;POINT (3 4)")],
        ColumnarInsertIntent::Put,
        &updates,
        20,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(tree(&core).entries().len(), 1);
    assert_eq!(tree(&core).entries()[0].bbox.min_lng, 1.0);
    assert_eq!(tree(&core).history_rows().live[0].sys_from, 20);
}

#[test]
fn repeated_keys_keep_each_actual_raised_ordinal() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let first = insert(
        &mut core,
        vec![row("a", "POINT (1 2)")],
        ColumnarInsertIntent::Insert,
        &[],
        1000,
    );
    assert_eq!(first.status, Status::Ok, "{:?}", first.error_code);
    let response = insert(
        &mut core,
        vec![row("a", "POINT (3 4)"), row("a", "POINT (5 6)")],
        ColumnarInsertIntent::Put,
        &[],
        10,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let history = tree(&core).history_rows();
    assert_eq!(history.live[0].sys_from, 1002);
    assert_eq!(history.ended.len(), 2);
    assert_eq!(
        (history.ended[0].sys_from, history.ended[0].sys_to),
        (1000, 1001)
    );
    assert_eq!(
        (history.ended[1].sys_from, history.ended[1].sys_to),
        (1001, 1002)
    );
    assert_eq!(tree(&core).entries()[0].bbox.min_lng, 5.0);
}

#[test]
fn invalid_geometry_leaves_all_source_rows_and_indexes_untouched() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let response = insert(
        &mut core,
        vec![row("a", "POINT (1 2)"), row("b", "POINT (broken)")],
        ColumnarInsertIntent::Insert,
        &[],
        10,
    );
    assert_ne!(response.status, Status::Ok);
    let engine = core
        .columnar_engines
        .get(&(
            DatabaseId::DEFAULT,
            TenantId::new(1),
            COLLECTION.to_string(),
        ))
        .expect("engine");
    assert_eq!(engine.live_row_count(), 0);
    assert!(core.spatial_indexes.is_empty());
    assert!(core.spatial_doc_map.is_empty());
}

#[test]
fn accepted_null_geometry_ends_the_prior_index_entry() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let first = insert(
        &mut core,
        vec![row("a", "POINT (1 2)")],
        ColumnarInsertIntent::Insert,
        &[],
        10,
    );
    assert_eq!(first.status, Status::Ok, "{:?}", first.error_code);
    let replacement = Value::Object(std::collections::HashMap::from([
        ("id".to_string(), Value::String("a".to_string())),
        ("geom".to_string(), Value::Null),
        ("v".to_string(), Value::Integer(2)),
    ]));
    let response = insert(
        &mut core,
        vec![replacement],
        ColumnarInsertIntent::Put,
        &[],
        20,
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert!(tree(&core).is_empty());
    assert!(core.spatial_doc_map.is_empty());
    let history = tree(&core).history_rows();
    assert_eq!(history.ended.len(), 1);
    assert_eq!(
        (history.ended[0].sys_from, history.ended[0].sys_to),
        (10, 20)
    );
}

#[test]
fn restore_projection_preserves_stamps_and_excludes_clone_copy_skips() {
    use super::row_ingest::RowIngestParams;
    use nodedb_types::columnar::RestoredVersion;

    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let first = insert(
        &mut core,
        vec![row("a", "POINT (1 2)")],
        ColumnarInsertIntent::Insert,
        &[],
        10,
    );
    assert_eq!(first.status, Status::Ok, "{:?}", first.error_code);
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        COLLECTION.to_string(),
    );
    let rows = [row("a", "SRID=3857;POINT (3 4)"), row("b", "POINT (5 6)")];
    let versions = [
        RestoredVersion {
            sys_from: 30,
            sys_to: None,
            clone_copy: true,
        },
        RestoredVersion {
            sys_from: 40,
            sys_to: None,
            clone_copy: false,
        },
    ];
    let schema = schema();
    let outcome = core
        .insert_columnar_rows(
            &task(),
            RowIngestParams {
                engine_key: &key,
                schema: &schema,
                bitemporal: false,
                system_from: None,
                intent: ColumnarInsertIntent::Restore,
                on_conflict_updates: &[],
                surrogates: &[],
                ndb_rows: &rows,
                restored_versions: &versions,
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                provenance: None,
                collect_stored_rows: true,
                collect_events: false,
            },
        )
        .unwrap_or_else(|response| panic!("restore: {:?}", response.error_code));
    assert_eq!(outcome.accepted, 1);
    assert_eq!(outcome.stored_rows.len(), 1);
    assert_eq!(outcome.geometry_rows.len(), 1);
    assert_eq!(outcome.geometry_rows[0].1, 40);
    core.publish_columnar_geometry(&task(), COLLECTION, outcome.geometry_rows);
    let history = tree(&core).history_rows();
    assert_eq!(history.live.len(), 2);
    assert!(history.ended.is_empty());
    let mut starts: Vec<_> = history.live.iter().map(|entry| entry.sys_from).collect();
    starts.sort_unstable();
    assert_eq!(starts, [10, 40]);
}

fn repeated_key_rollback(existing: bool) {
    use crate::data::executor::handlers::transaction::undo::UndoEntry;

    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let seeded = insert(
        &mut core,
        vec![row("kept", "POINT (8 9)")],
        ColumnarInsertIntent::Insert,
        &[],
        1,
    );
    assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);
    if existing {
        for (geometry, stamp) in [("POINT (1 2)", 10), ("POINT (3 4)", 20)] {
            let response = insert(
                &mut core,
                vec![row("a", geometry)],
                ColumnarInsertIntent::Put,
                &[],
                stamp,
            );
            assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
        }
    }
    let before_history = tree(&core).history_rows();
    let before_entries: Vec<_> = tree(&core)
        .entries()
        .iter()
        .map(|entry| (entry.id, entry.bbox))
        .collect();
    let before_mapping = core.spatial_doc_map.clone();
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        COLLECTION.to_string(),
    );
    let engine = core.columnar_engines.get(&key).expect("engine");
    let before_source = engine
        .stored_versions(&[], &[], None)
        .expect("source versions");
    let row_count_before = engine.memtable().row_count();
    let rows = vec![row("a", "POINT (5 6)"), row("a", "POINT (6 7)")];
    let schema = schema();
    let values: Vec<_> = rows
        .iter()
        .map(|row| {
            let Value::Object(object) = row else {
                panic!("row object")
            };
            let temporal = crate::data::executor::ingest_valid_time::IngestTemporal {
                collection: "places",
                bitemporal: false,
                origin: crate::data::executor::ingest_valid_time::RowOrigin::Write,
            };
            super::restore_ingest::schema_row_values(&schema, &temporal, object).expect("row cells")
        })
        .collect();
    let (inserted_pks, displaced) =
        core.columnar_insert_undo_state(&key, &values, ColumnarInsertIntent::Put);
    let mut undo = vec![UndoEntry::ColumnarInsert {
        collection_key: key.clone(),
        row_count_before,
        inserted_pks,
        displaced,
    }];
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("schema bytes");
    let response = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Put,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: Some(30),
            restored_versions: &[],
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: Some(&mut undo),
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    core.rollback_undo_log(DatabaseId::DEFAULT.as_u64(), 1, undo)
        .expect("rollback");
    assert_eq!(
        core.columnar_engines
            .get(&key)
            .expect("engine")
            .stored_versions(&[], &[], None)
            .expect("source versions"),
        before_source
    );
    assert_eq!(tree(&core).history_rows(), before_history);
    let after_entries: Vec<_> = tree(&core)
        .entries()
        .iter()
        .map(|entry| (entry.id, entry.bbox))
        .collect();
    assert_eq!(after_entries, before_entries);
    assert_eq!(core.spatial_doc_map, before_mapping);
}

#[test]
fn repeated_fresh_key_rollback_removes_all_spatial_versions() {
    repeated_key_rollback(false);
}

#[test]
fn repeated_existing_key_rollback_restores_exact_spatial_history() {
    repeated_key_rollback(true);
}

#[test]
fn restore_indexes_ended_and_open_geometry_versions() {
    use crate::data::executor::handlers::columnar_write::row_ingest::RowIngestParams;
    use nodedb_types::columnar::RestoredVersion;

    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let key = (
        DatabaseId::DEFAULT,
        TenantId::new(1),
        COLLECTION.to_string(),
    );
    let schema = schema();
    let engine = nodedb_columnar::MutationEngine::new(COLLECTION.to_string(), schema.clone());
    core.columnar_engines.insert(key.clone(), engine);

    let rows = [row("a", "POINT (1 2)"), row("a", "POINT (5 6)")];
    let versions = [
        RestoredVersion {
            sys_from: 10,
            sys_to: Some(20),
            clone_copy: false,
        },
        RestoredVersion {
            sys_from: 20,
            sys_to: None,
            clone_copy: false,
        },
    ];
    let outcome = core
        .insert_columnar_rows(
            &task(),
            RowIngestParams {
                engine_key: &key,
                schema: &schema,
                bitemporal: false,
                system_from: None,
                intent: ColumnarInsertIntent::Restore,
                on_conflict_updates: &[],
                surrogates: &[],
                ndb_rows: &rows,
                restored_versions: &versions,
                rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
                provenance: None,
                collect_stored_rows: false,
                collect_events: false,
            },
        )
        .unwrap_or_else(|response| panic!("restore: {:?}", response.error_code));
    assert_eq!(outcome.geometry_rows.len(), 2);
    assert_eq!(outcome.geometry_rows[0].1, 10);
    assert_eq!(outcome.geometry_rows[0].2, Some(20));
    assert_eq!(outcome.geometry_rows[1].1, 20);
    assert_eq!(outcome.geometry_rows[1].2, None);

    core.publish_columnar_geometry(&task(), COLLECTION, outcome.geometry_rows);
    let history = tree(&core).history_rows();
    assert_eq!(history.live.len(), 1);
    assert_eq!(history.live[0].sys_from, 20);
    assert_eq!(history.ended.len(), 1);
    assert_eq!(history.ended[0].sys_from, 10);
    assert_eq!(history.ended[0].sys_to, 20);
}

#[test]
fn rolling_back_a_restore_drops_its_ended_spatial_versions() {
    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let seeded = insert(
        &mut core,
        vec![row("kept", "POINT (8 9)")],
        ColumnarInsertIntent::Insert,
        &[],
        1,
    );
    assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);
    let before_history = tree(&core).history_rows();
    let before_mapping = core.spatial_doc_map.clone();

    let rows = vec![row("a", "POINT (1 2)"), row("a", "POINT (5 6)")];
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
    let schema_bytes = zerompk::to_msgpack_vec(&schema()).expect("schema bytes");
    let versions = [
        nodedb_types::columnar::RestoredVersion {
            sys_from: 10,
            sys_to: Some(20),
            clone_copy: false,
        },
        nodedb_types::columnar::RestoredVersion {
            sys_from: 20,
            sys_to: None,
            clone_copy: false,
        },
    ];
    let mut undo = Vec::new();
    let response = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Restore,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &versions,
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: Some(&mut undo),
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(tree(&core).ended_len(), 1);

    core.rollback_undo_log(DatabaseId::DEFAULT.as_u64(), 1, undo)
        .expect("rollback");
    assert_eq!(tree(&core).history_rows(), before_history);
    assert_eq!(tree(&core).entries().len(), 1);
    assert_eq!(core.spatial_doc_map, before_mapping);
}

/// Restore the versions `intervals` of row `a`, all at one point. Record
/// the undo of their geometry entries on `undo`.
fn restore_a(
    core: &mut CoreLoop,
    intervals: &[(i64, Option<i64>)],
    undo: &mut Vec<crate::data::executor::handlers::transaction::undo::UndoEntry>,
) {
    let rows = vec![row("a", "POINT (1 2)"); intervals.len()];
    let payload = nodedb_types::value_to_msgpack(&Value::Array(rows)).expect("payload");
    let schema_bytes = zerompk::to_msgpack_vec(&schema()).expect("schema bytes");
    let versions: Vec<_> = intervals
        .iter()
        .map(
            |&(sys_from, sys_to)| nodedb_types::columnar::RestoredVersion {
                sys_from,
                sys_to,
                clone_copy: false,
            },
        )
        .collect();
    let response = core.execute_columnar_insert(
        &task(),
        ColumnarInsertParams {
            collection: COLLECTION,
            payload: &payload,
            format: "msgpack",
            intent: ColumnarInsertIntent::Restore,
            on_conflict_updates: &[],
            surrogates: &[],
            schema_bytes: &schema_bytes,
            provenance: None,
            system_from: None,
            restored_versions: &versions,
            rls_write_check: &RlsWriteCheck::already_decided_elsewhere(),
            returning: None,
            rls_filters: &[],
            spatial_undo: Some(undo),
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
}

/// The row count of a spatial read at the cut `ordinal`.
fn spatial_rows_at(core: &mut CoreLoop, ordinal: i64) -> usize {
    use nodedb_types::geometry::{Geometry, SridGeometry};

    let response = core.execute_spatial_scan(
        crate::data::executor::handlers::spatial::SpatialScanParams {
            task: &task(),
            tid: 1,
            collection: COLLECTION,
            field: "geom",
            predicate: &nodedb_physical::physical_plan::SpatialPredicate::DWithin,
            query_geometry: &SridGeometry::wgs84(Geometry::point(1.0, 2.0)),
            distance_meters: 1_000.0,
            attribute_filters: &[],
            limit: 100,
            projection: &[],
            rls_filters: &[],
            prefilter: None,
            system_time: nodedb_types::SystemTimeScope::Pinned {
                ordinal,
                cut_marker: 0,
            },
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let rows: Vec<Value> = zerompk::from_msgpack(response.payload.as_bytes()).expect("rows");
    rows.len()
}

/// A core whose row `a` is live from 5.
fn core_with_a_live_from_5(directory: &std::path::Path) -> CoreLoop {
    let (mut core, _, _) = make_core_with_dir(directory);
    let seeded = insert(
        &mut core,
        vec![row("a", "POINT (1 2)")],
        ColumnarInsertIntent::Insert,
        &[],
        5,
    );
    assert_eq!(seeded.status, Status::Ok, "{:?}", seeded.error_code);
    assert_eq!(tree(&core).history_rows().live[0].sys_from, 5);
    core
}

#[test]
fn a_restore_over_a_live_key_leaves_one_entry_per_cut() {
    let directory = tempfile::tempdir().expect("directory");
    let mut core = core_with_a_live_from_5(directory.path());
    let before_history = tree(&core).history_rows();
    let before_mapping = core.spatial_doc_map.clone();

    let mut undo = Vec::new();
    restore_a(
        &mut core,
        &[(5, Some(10)), (10, Some(20)), (20, None)],
        &mut undo,
    );

    for (cut, expected) in [(4, 0), (5, 1), (7, 1), (10, 1), (15, 1), (20, 1), (25, 1)] {
        assert_eq!(spatial_rows_at(&mut core, cut), expected, "cut {cut}");
    }
    let history = tree(&core).history_rows();
    assert_eq!(history.live.len(), 1);
    assert_eq!(history.live[0].sys_from, 20);
    let ended: Vec<_> = history
        .ended
        .iter()
        .map(|entry| (entry.sys_from, entry.sys_to))
        .collect();
    assert_eq!(ended, [(5, 10), (10, 20)]);

    core.rollback_undo_log(DatabaseId::DEFAULT.as_u64(), 1, undo)
        .expect("rollback");
    assert_eq!(tree(&core).history_rows(), before_history);
    assert_eq!(tree(&core).entries().len(), 1);
    assert_eq!(core.spatial_doc_map, before_mapping);
}

/// The restored history ends at 20, where the version `[20, 20)` marks a
/// delete. No cut sees that version, so it adds no entry.
#[test]
fn a_restore_of_ended_versions_ends_the_live_entry() {
    let directory = tempfile::tempdir().expect("directory");
    let mut core = core_with_a_live_from_5(directory.path());
    let before_history = tree(&core).history_rows();
    let before_mapping = core.spatial_doc_map.clone();

    let mut undo = Vec::new();
    restore_a(
        &mut core,
        &[(7, Some(10)), (10, Some(20)), (20, Some(20))],
        &mut undo,
    );

    for (cut, expected) in [(4, 0), (6, 1), (8, 1), (15, 1), (20, 0), (25, 0)] {
        assert_eq!(spatial_rows_at(&mut core, cut), expected, "cut {cut}");
    }
    assert!(tree(&core).is_empty());
    assert_eq!(tree(&core).ended_len(), 3);

    core.rollback_undo_log(DatabaseId::DEFAULT.as_u64(), 1, undo)
        .expect("rollback");
    assert_eq!(tree(&core).history_rows(), before_history);
    assert_eq!(tree(&core).entries().len(), 1);
    assert_eq!(core.spatial_doc_map, before_mapping);
}

/// A restored key installs through its redo record on every replica. Each
/// version it carries is found by a spatial read at a cut inside its interval.
#[test]
fn a_restore_record_indexes_every_version_of_the_key() {
    use crate::data::executor::wal_replay_columnar_truncate::TruncateFloors;
    use crate::wal::{ColumnarRestoreRedo, ColumnarRestoreVersion};

    let directory = tempfile::tempdir().expect("directory");
    let (mut core, _, _) = make_core_with_dir(directory.path());
    let version = |sys_from, sys_to| ColumnarRestoreVersion {
        row: nodedb_types::value_to_msgpack(&row("a", "POINT (1 2)")).expect("row"),
        sys_from,
        sys_to,
    };
    let payload = ColumnarRestoreRedo {
        collection: COLLECTION.to_string(),
        schema_bytes: zerompk::to_msgpack_vec(&schema()).expect("schema bytes"),
        surrogate: 7,
        versions: vec![version(10, Some(20)), version(20, None)],
    }
    .encode()
    .expect("payload");

    let written = core.try_replay_columnar_restore(
        &payload,
        1,
        DatabaseId::DEFAULT,
        100,
        &nodedb_wal::TombstoneSet::new(),
        &TruncateFloors::default(),
    );
    assert_eq!(written, Some(2));

    for (cut, expected) in [(5, 0), (10, 1), (15, 1), (20, 1), (25, 1)] {
        assert_eq!(spatial_rows_at(&mut core, cut), expected, "cut {cut}");
    }
    let history = tree(&core).history_rows();
    assert_eq!(history.live.len(), 1);
    assert_eq!(history.live[0].sys_from, 20);
    assert_eq!(history.ended.len(), 1);
    assert_eq!(
        (history.ended[0].sys_from, history.ended[0].sys_to),
        (10, 20)
    );
}
