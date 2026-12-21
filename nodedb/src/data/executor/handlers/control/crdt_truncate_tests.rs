use nodedb_physical::physical_plan::ValidTimeChange;
use nodedb_types::Surrogate;

use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::control::crdt_doc::CrdtDocUpsert;
use crate::engine::document::store::CollectionConfig;
use crate::types::{DatabaseId, TenantId};

const DB: u64 = 0;
const TID: u64 = 1;
const COLL: &str = "notes";

/// Upsert row `id` with surrogate `surrogate`. The fields name the row
/// under `id`, as a SQL INSERT row does.
fn upsert(core: &mut CoreLoop, task: &ExecutionTask, id: &str, surrogate: u32) {
    let fields = std::collections::HashMap::from([
        ("id".to_string(), nodedb_types::Value::String(id.into())),
        ("body".to_string(), nodedb_types::Value::String("x".into())),
    ]);
    let fields = nodedb_physical::physical_plan::encode_fields_body(&fields).expect("fields body");
    let response = core.execute_crdt_doc_upsert(
        task,
        CrdtDocUpsert {
            collection: COLL,
            document_id: id,
            fields: &fields,
            surrogate: Surrogate::new(surrogate),
            partial: false,
            valid_time: ValidTimeChange::default(),
            returning: None,
            rls_filters: &[],
            judge_guards: true,
        },
    );
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
}

fn loro_rows(core: &mut CoreLoop) -> Vec<String> {
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("engine")
        .row_ids(COLL)
}

fn stored(core: &CoreLoop, surrogate: u32) -> Option<Vec<u8>> {
    core.sparse
        .get(
            DB,
            TID,
            COLL,
            &StorageKey::for_surrogate(Surrogate::new(surrogate)),
        )
        .expect("read back")
}

fn truncated_count(response: &Response) -> serde_json::Value {
    let payload =
        nodedb_types::json_from_msgpack(response.payload.as_bytes()).expect("payload decodes");
    payload["truncated"].clone()
}

/// The truncate removes every row from the Loro document and from its
/// projection, and counts the projected rows.
#[test]
fn a_crdt_truncate_empties_both_stores() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    upsert(&mut core, &task, "n1", 7);
    upsert(&mut core, &task, "n2", 8);
    assert_eq!(loro_rows(&mut core).len(), 2);

    let response = core.execute_crdt_doc_truncate(&task, COLL, None);

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(truncated_count(&response), serde_json::json!(2));
    assert!(loro_rows(&mut core).is_empty(), "the Loro rows remain");
    assert!(stored(&core, 7).is_none());
    assert!(stored(&core, 8).is_none());
}

/// A Loro row with no projection takes its tombstone too, and counts
/// no removed row.
#[test]
fn a_crdt_truncate_tombstones_an_unprojected_loro_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    core.get_crdt_engine(DatabaseId::DEFAULT, TenantId::new(TID))
        .expect("engine")
        .doc_upsert(COLL, "loose", &[("body", loro::LoroValue::I64(1))])
        .expect("loro write");

    let response = core.execute_crdt_doc_truncate(&task, COLL, None);

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    assert_eq!(truncated_count(&response), serde_json::json!(0));
    assert!(loro_rows(&mut core).is_empty());
}

/// A bitemporal collection closes each row's current version and keeps
/// the version before it.
#[test]
fn a_bitemporal_crdt_truncate_keeps_history() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let mut config = CollectionConfig::new(COLL);
    config.bitemporal = true;
    core.doc_configs.insert(
        (DatabaseId::DEFAULT, TenantId::new(TID), COLL.to_string()),
        config,
    );
    upsert(&mut core, &task, "n1", 7);
    let before = core.bitemporal_ordinal();

    let response = core.execute_crdt_doc_truncate(&task, COLL, None);

    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    let key = StorageKey::for_surrogate(Surrogate::new(7));
    let current = core
        .sparse
        .versioned_get_as_of(DB, TID, COLL, &key, None, None)
        .expect("current read");
    assert!(current.is_none(), "the row has no current version");
    let earlier = core
        .sparse
        .versioned_get_as_of(DB, TID, COLL, &key, Some(before), None)
        .expect("history read");
    assert!(earlier.is_some(), "the row keeps its history");
    assert!(loro_rows(&mut core).is_empty());
}
