use nodedb_physical::physical_plan::{DocumentOp, PhysicalPlan};
use nodedb_types::{DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, TenantId};

use super::super::CoreLoop;
use super::super::tests::{make_core_with_dir, make_request};
use crate::bridge::envelope::Status;
use crate::data::executor::task::ExecutionTask;
use crate::engine::document::store::CollectionConfig;
use crate::engine::sparse::btree::MaintainedIndexSet;

const COLLECTION: &str = "top_level_rows";

fn put(core: &mut CoreLoop, value: serde_json::Value) {
    let response = core.execute(&ExecutionTask::new(make_request(PhysicalPlan::Document(
        DocumentOp::PointPut {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
            document_id: "r1".into(),
            value: nodedb_types::json_to_msgpack(&value).expect("encode"),
            surrogate: Surrogate::new(1),
            pk_bytes: b"r1".to_vec(),
            returning: None,
            rls_filters: Vec::new(),
            resolved_sum_targets: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            valid_time: Default::default(),
            expected_version: None,
        },
    ))));

    assert_eq!(response.status, Status::Ok, "{response:?}");
}

fn rows(core: &CoreLoop, path: &str, value: &str) -> usize {
    let encoded = if let Ok(i) = value.parse::<i64>() {
        crate::engine::sparse::btree_versioned::encode_i64(i)
    } else {
        crate::engine::sparse::btree_versioned::encode_text(value)
    };
    core.sparse
        .versioned_index_lookup_as_of(0, 1, COLLECTION, path, &encoded, None)
        .expect("lookup")
        .len()
}

/// Every field of the collection's stored index keys.
fn fields(core: &CoreLoop) -> std::collections::BTreeSet<String> {
    let prefix = format!("0:1:{COLLECTION}:");
    core.sparse
        .scan_versioned_indexes_for_tenant(0, 1)
        .expect("scan")
        .into_iter()
        .filter_map(|(key, _)| {
            key.strip_prefix(prefix.as_str())
                .and_then(|rest| rest.split_once(':'))
                .map(|(field, _)| field.to_string())
        })
        .collect()
}

#[test]
fn top_level_mode_indexes_each_scalar_key_and_tombstones_a_dropped_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _requests, _responses) = make_core_with_dir(dir.path());
    core.seed_doc_configs(&[(
        (DatabaseId::DEFAULT, TenantId::new(1), COLLECTION.into()),
        CollectionConfig::new(COLLECTION),
    )]);
    let mut set = MaintainedIndexSet::empty(0, 1, COLLECTION);
    set.top_level = true;
    core.maintained_indexes.install(&set).expect("install");

    put(
        &mut core,
        serde_json::json!({"city": "oslo", "n": 3, "tags": ["a"], "nested": {"x": 1}}),
    );
    assert_eq!(rows(&core, "$.city", "oslo"), 1);
    assert_eq!(rows(&core, "$.n", "3"), 1);
    assert_eq!(
        fields(&core),
        ["$.city", "$.n"].map(String::from).into(),
        "one entry per scalar top-level key"
    );

    put(&mut core, serde_json::json!({"n": 4}));
    assert_eq!(rows(&core, "$.city", "oslo"), 0, "a dropped key tombstones");
    assert_eq!(rows(&core, "$.n", "3"), 0);
    assert_eq!(rows(&core, "$.n", "4"), 1);
}
