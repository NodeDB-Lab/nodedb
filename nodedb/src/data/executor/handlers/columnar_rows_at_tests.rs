use nodedb_types::Value;
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};

use super::*;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::types::{DatabaseId, TenantId};

const COLL: &str = "plain_at";

/// Insert one row per `(id, v, system_from)`, each at its ordinal.
fn insert_at(core: &mut CoreLoop, rows: &[(i64, i64, i64)]) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid schema");
    let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
    for (id, v, system_from) in rows {
        let row = Value::Object(std::collections::HashMap::from([
            ("id".to_string(), Value::Integer(*id)),
            ("v".to_string(), Value::Integer(*v)),
        ]));
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row])).expect("encode row");
        let resp = core.execute_columnar_insert(
            &make_default_task(),
            crate::data::executor::handlers::columnar_write::ColumnarInsertParams {
                collection: COLL,
                payload: &payload,
                format: "msgpack",
                intent: nodedb_physical::physical_plan::ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: Some(*system_from),
                restored_versions: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::already_decided_elsewhere(),
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(
            resp.status,
            crate::bridge::envelope::Status::Ok,
            "insert: {:?}",
            resp.error_code
        );
    }
}

/// The `v` of every row visible at `system_as_of`, sorted.
fn values_at(core: &CoreLoop, system_as_of: Option<i64>) -> Vec<i64> {
    let key = (
        make_default_task().request.database_id,
        TenantId::new(1),
        COLL.to_string(),
    );
    let mut out = Vec::new();
    core.for_each_columnar_row_at(&key, system_as_of, &[], "test", |row| {
        if let Some(Value::Integer(v)) = row.values.get(1) {
            out.push(*v);
        }
        Ok(())
    })
    .expect("rows read");
    out.sort_unstable();
    out
}

/// A read at an ordinal sees each key's version current then. A write
/// after the ordinal is not seen. The current read sees the newest.
#[test]
fn rows_at_a_cut_are_the_versions_current_then() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    assert_eq!(make_default_task().request.database_id, DatabaseId::DEFAULT);
    let base = 1_700_000_000_000 * nodedb_types::NANOS_PER_MS;
    insert_at(&mut core, &[(1, 10, base + 10), (2, 5, base + 10)]);
    // A concurrent commit after the snapshot at `base + 15`.
    insert_at(&mut core, &[(1, 20, base + 20), (3, 7, base + 20)]);

    assert!(values_at(&core, Some(base + 9)).is_empty());
    assert_eq!(values_at(&core, Some(base + 15)), vec![5, 10]);
    assert_eq!(values_at(&core, None), vec![5, 7, 20]);
}

/// A read of one key at an ordinal finds the version the visit of every row
/// finds.
#[test]
fn one_row_at_a_cut_is_the_version_current_then() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let base = 1_700_000_000_000 * nodedb_types::NANOS_PER_MS;
    insert_at(&mut core, &[(1, 10, base + 10)]);
    insert_at(&mut core, &[(1, 20, base + 20), (3, 7, base + 20)]);

    let key = (DatabaseId::DEFAULT, TenantId::new(1), COLL.to_string());
    let v_at = |id: i64, at: Option<i64>| {
        let pk = nodedb_columnar::pk_index::encode_pk(&Value::Integer(id));
        core.read_columnar_row_at(&key, &pk, at)
            .expect("row reads")
            .and_then(|row| row.values.get(1).cloned())
    };
    assert_eq!(v_at(1, Some(base + 9)), None);
    assert_eq!(v_at(1, Some(base + 15)), Some(Value::Integer(10)));
    assert_eq!(v_at(1, None), Some(Value::Integer(20)));
    assert_eq!(v_at(3, Some(base + 15)), None);
    assert_eq!(v_at(3, Some(base + 20)), Some(Value::Integer(7)));
    assert_eq!(v_at(4, None), None);
}
