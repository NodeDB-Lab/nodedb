use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::engine::document::store::{CollectionConfig, IndexPath};
use crate::types::{DatabaseId, TenantId};

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "notes";
const DOC: &str = "n1";
const SURROGATE: Surrogate = Surrogate(7);

/// The typed fields body of the JSON object `fields_json`.
fn fields_body(fields_json: &str) -> Vec<u8> {
    let json: serde_json::Value = sonic_rs::from_str(fields_json).expect("fields JSON");
    let nodedb_types::Value::Object(fields) = nodedb_types::conversion::json_to_value(json) else {
        panic!("fields JSON is an object");
    };
    nodedb_physical::physical_plan::encode_fields_body(&fields).expect("fields body encodes")
}

fn upsert(core: &mut CoreLoop, task: &ExecutionTask, fields_json: &str) -> Response {
    let fields = fields_body(fields_json);
    core.execute_crdt_doc_upsert(
        task,
        CrdtDocUpsert {
            collection: COLL,
            document_id: DOC,
            fields: &fields,
            surrogate: SURROGATE,
            partial: false,
            valid_time: ValidTimeChange::default(),
            returning: None,
            rls_filters: &[],
            judge_guards: true,
        },
    )
}

fn delete(core: &mut CoreLoop, task: &ExecutionTask) -> Response {
    core.execute_crdt_doc_delete(
        task,
        CrdtDocDelete {
            collection: COLL,
            document_id: DOC,
            surrogate: Some(SURROGATE),
            returning: None,
            rls_filters: &[],
        },
    )
}

fn crdt_row(core: &mut CoreLoop) -> Option<loro::LoroValue> {
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("engine")
        .read_row(COLL, DOC)
}

fn crdt_version(core: &mut CoreLoop) -> String {
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("engine")
        .version_vector_json(COLL)
        .expect("version")
}

fn i64_field(row: &loro::LoroValue, key: &str) -> Option<i64> {
    let loro::LoroValue::Map(map) = row else {
        return None;
    };
    match map.get(key) {
        Some(loro::LoroValue::I64(n)) => Some(*n),
        _ => None,
    }
}

/// Make the storage step of the next write fail: the collection gets an
/// index path, and its stored row an undecodable body. A write that reads
/// the prior row to diff its index entries then refuses.
fn break_stored_row(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLL);
    config.index_paths.push(IndexPath::new("a"));
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
        config,
    );
    core.maintain_registered_paths_for_test();
    let key = StorageKey::for_surrogate(SURROGATE);
    core.sparse
        .put(DB, TID, COLL, &key, &[0xc1], core.bitemporal_ordinal())
        .expect("overwrite the stored row");
    core.doc_cache.invalidate(DB, TID, COLL, &key);
}

/// A CRDT delete whose storage step fails leaves the row readable from
/// the CRDT state, as storage still holds it.
#[test]
fn a_refused_crdt_delete_leaves_the_crdt_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    assert_eq!(
        upsert(&mut core, &task, r#"{"a":1,"b":2}"#).status,
        Status::Ok
    );
    break_stored_row(&mut core);

    let resp = delete(&mut core, &task);
    assert_eq!(resp.status, Status::Error, "the storage step must refuse");
    assert!(
        !matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RollbackFailed { .. })
        ),
        "the refusal must reverse cleanly, got {:?}",
        resp.error_code
    );
    let row = crdt_row(&mut core).expect("the CRDT row must survive the refused delete");
    assert_eq!(i64_field(&row, "a"), Some(1));
    assert_eq!(i64_field(&row, "b"), Some(2));
    assert!(
        core.sparse
            .get(DB, TID, COLL, &StorageKey::for_surrogate(SURROGATE))
            .expect("read back")
            .is_some(),
        "the refused delete leaves the stored row"
    );
}

/// A committed CRDT delete removes the row from both the CRDT state and
/// storage.
#[test]
fn a_crdt_delete_removes_the_row_from_both_stores() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    assert_eq!(upsert(&mut core, &task, r#"{"a":1}"#).status, Status::Ok);

    assert_eq!(delete(&mut core, &task).status, Status::Ok);
    assert!(crdt_row(&mut core).is_none());
    assert!(
        core.sparse
            .get(DB, TID, COLL, &StorageKey::for_surrogate(SURROGATE))
            .expect("read back")
            .is_none()
    );
}

/// A CRDT upsert whose sparse projection fails leaves the Loro document
/// as it was: the write ran on a fork the refusal dropped, so no
/// operation reached the document.
#[test]
fn a_refused_crdt_upsert_puts_the_crdt_row_back() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    assert_eq!(
        upsert(&mut core, &task, r#"{"a":1,"b":2}"#).status,
        Status::Ok
    );
    let before = crdt_row(&mut core);
    let version_before = crdt_version(&mut core);
    break_stored_row(&mut core);

    let resp = upsert(&mut core, &task, r#"{"a":5,"c":3}"#);
    assert_eq!(resp.status, Status::Error, "the projection must refuse");
    assert!(
        !matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::RollbackFailed { .. })
        ),
        "the refusal must reverse cleanly, got {:?}",
        resp.error_code
    );
    assert_eq!(
        crdt_row(&mut core),
        before,
        "the refused upsert leaves the CRDT row as it was"
    );
    assert_eq!(
        crdt_version(&mut core),
        version_before,
        "no operation of the refused upsert reached the document"
    );
}

/// The materialized row is a native object body: a typed field written
/// through the CRDT reads back from the sparse store with its type.
#[test]
fn the_materialized_row_is_a_typed_native_body() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let fields = std::collections::HashMap::from([(
        "price".to_string(),
        nodedb_types::Value::Decimal("12.50".parse().expect("decimal literal")),
    )]);
    let body = nodedb_physical::physical_plan::encode_fields_body(&fields).expect("fields body");
    let resp = core.execute_crdt_doc_upsert(
        &task,
        CrdtDocUpsert {
            collection: COLL,
            document_id: DOC,
            fields: &body,
            surrogate: SURROGATE,
            partial: false,
            valid_time: ValidTimeChange::default(),
            returning: None,
            rls_filters: &[],
            judge_guards: true,
        },
    );
    assert_eq!(resp.status, Status::Ok, "got {:?}", resp.error_code);
    let stored = core
        .sparse
        .get(DB, TID, COLL, &StorageKey::for_surrogate(SURROGATE))
        .expect("read back")
        .expect("the row is materialized");
    let decoded = crate::data::executor::doc_format::decode_document_value(&stored)
        .expect("the stored body decodes");
    let nodedb_types::Value::Object(row) = decoded else {
        panic!("the stored body is an object");
    };
    match row.get("price") {
        Some(nodedb_types::Value::Decimal(d)) => assert_eq!(d.to_string(), "12.50"),
        other => panic!("price is stored as a Decimal, got {other:?}"),
    }
}

/// Register `notes` as a CRDT collection whose `a` must be a present INT.
fn guard_a(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new(COLL);
    config.crdt_enabled = true;
    config.type_guards =
        crate::data::executor::enforcement::typeguard::CompiledTypeGuard::compile_all(
            COLL,
            &[nodedb_types::TypeGuardFieldDef {
                field: "a".to_string(),
                type_expr: "INT".to_string(),
                required: true,
                check_expr: None,
                default_expr: None,
                value_expr: None,
            }],
        );
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
        config,
    );
}

fn partial_set(core: &mut CoreLoop, task: &ExecutionTask, fields_json: &str) -> Response {
    let fields = fields_body(fields_json);
    core.execute_crdt_doc_upsert(
        task,
        CrdtDocUpsert {
            collection: COLL,
            document_id: DOC,
            fields: &fields,
            surrogate: SURROGATE,
            partial: true,
            valid_time: ValidTimeChange::default(),
            returning: None,
            rls_filters: &[],
            judge_guards: true,
        },
    )
}

/// The merged row a CRDT write produces is judged by the typeguards, and
/// a refused write puts the Loro row back.
#[test]
fn a_crdt_write_violating_a_typeguard_is_refused() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    guard_a(&mut core);
    assert_eq!(upsert(&mut core, &task, r#"{"a":1}"#).status, Status::Ok);
    let before = crdt_row(&mut core);

    let resp = upsert(&mut core, &task, r#"{"b":2}"#);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::TypeGuardViolation { .. })
        ),
        "a full replace without `a` must be refused, got {:?}",
        resp.error_code
    );
    assert_eq!(crdt_row(&mut core), before);

    let resp = partial_set(&mut core, &task, r#"{"a":"text"}"#);
    assert!(
        matches!(
            resp.error_code.as_deref(),
            Some(ErrorCode::TypeGuardViolation { .. })
        ),
        "a partial UPDATE assigning a non-INT must be refused, got {:?}",
        resp.error_code
    );
    assert_eq!(crdt_row(&mut core), before);

    assert_eq!(
        partial_set(&mut core, &task, r#"{"b":2}"#).status,
        Status::Ok,
        "a partial UPDATE that leaves `a` intact lands"
    );
}
