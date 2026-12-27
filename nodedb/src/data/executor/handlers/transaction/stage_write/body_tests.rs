// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{EnforcementOptions, StorageMode, ValidTimeBounds};
use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
use nodedb_types::{Surrogate, Value};

use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::document::write::RegisterDocumentCollectionParams;
use crate::data::executor::strict_format;

#[test]
fn staged_bitemporal_strict_body_injects_rowid_and_materializes_strict_defaults() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let tid = 1u64;
    let collection = "strict_bt";

    let schema = StrictSchema::new_bitemporal(vec![
        ColumnDef::required("_rowid", ColumnType::Int64).with_primary_key(),
        ColumnDef::required("status", ColumnType::String).with_default("'active'"),
    ])
    .expect("bitemporal strict schema");

    let resp = core.execute_register_document_collection(
        &task,
        RegisterDocumentCollectionParams {
            tid,
            collection,
            indexes: &[],
            crdt_enabled: false,
            storage_mode: &StorageMode::Strict {
                schema: schema.clone(),
            },
            enforcement: &EnforcementOptions::default(),
            bitemporal: true,
            conflict_policy: None,
            timeseries: None,
            vector_primary: None,
            vector_fields: &[],
            declared_columns: &[],
            declared_key: None,
            text_fields: &nodedb_physical::physical_plan::TextFieldSet::default(),
            incarnation: nodedb_types::Hlc::ZERO,
            digest: 0,
            added_columns: &[],
            pending: None,
        },
    );
    assert_eq!(resp.status, Status::Ok, "{:?}", resp.error_code);

    let payload = zerompk::to_msgpack_vec(&Value::Object(std::collections::HashMap::new()))
        .expect("encode empty object");
    let encoded = core
        .stage_encode_put_body(
            task.request.database_id.as_u64(),
            tid,
            collection,
            Surrogate::new(42),
            &payload,
            ValidTimeBounds::default(),
        )
        .expect("staged strict body must inject _rowid and materialize strict default");

    let decoded = strict_format::binary_tuple_to_row_value(&encoded, &schema).expect("decode");
    let Value::Object(fields) = decoded else {
        panic!("expected object");
    };
    assert_eq!(fields.get("_rowid"), Some(&Value::Integer(42)));
    assert_eq!(
        fields.get("status"),
        Some(&Value::String("active".to_string()))
    );
}
