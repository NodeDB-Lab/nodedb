use super::*;
use crate::bridge::envelope::Status;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::doc_format;
use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::{StorageKey, Surrogate};

const TID: u64 = 1;
const COLLECTION: &str = "orders";

fn seed(core: &mut CoreLoop, database_id: u64, surrogate: u32, owner: &str) {
    let row = serde_json::json!({"owner": owner, "note": "old"});
    core.sparse
        .put(
            database_id,
            TID,
            COLLECTION,
            &StorageKey::for_surrogate(Surrogate(surrogate)),
            &doc_format::encode_to_msgpack(&row),
            core.bitemporal_ordinal(),
        )
        .expect("seed row");
}

fn note_of(core: &CoreLoop, database_id: u64, surrogate: u32) -> serde_json::Value {
    let stored = core
        .sparse
        .get(
            database_id,
            TID,
            COLLECTION,
            &StorageKey::for_surrogate(Surrogate(surrogate)),
        )
        .expect("read row")
        .expect("row exists");
    doc_format::decode_document(&stored)
        .expect("row decodes")
        .get("note")
        .cloned()
        .unwrap_or(serde_json::Value::Null)
}

#[test]
fn bulk_update_preserves_append_only_and_hash_chained_rows() {
    for hash_chain in [false, true] {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _req, _resp) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let database_id = task.request.database_id.as_u64();
        seed(&mut core, database_id, 1, "alice");
        let mut config = crate::engine::document::store::CollectionConfig::new(COLLECTION);
        config.enforcement.append_only = !hash_chain;
        config.enforcement.hash_chain = hash_chain;
        core.doc_configs.insert(
            (
                task.request.database_id,
                crate::types::TenantId::new(TID),
                COLLECTION.to_owned(),
            ),
            config,
        );
        let updates = [(
            "note".to_owned(),
            UpdateValue::Literal(
                nodedb_types::json_to_msgpack(&serde_json::json!("new")).expect("encode"),
            ),
        )];
        let response = core.execute_bulk_update(
            &task,
            TID,
            BulkUpdateParams {
                collection: COLLECTION,
                filter_bytes: &[],
                updates: &updates,
                returning: None,
                ollp_predicted_surrogates: None,
                ollp_predicted_edges: None,
                rls_filters: &[],
                rls_write_check: &nodedb_types::RlsWriteCheck::NoPolicyApplies,
                resolved_sum_targets: &[],
                declared_primary_key: None,
                valid_time: Default::default(),
            },
        );
        assert!(matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::AppendOnlyViolation { .. })
        ));
        assert!(response.write_set.is_empty());
        assert_eq!(note_of(&core, database_id, 1), serde_json::json!("old"));
    }
}

fn owner_policy(owner: &str) -> Vec<u8> {
    let filter = ScanFilter {
        field: "owner".into(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: nodedb_types::Value::String(owner.into()),
        clauses: Vec::new(),
        expr: None,
    };
    zerompk::to_msgpack_vec(&vec![filter]).expect("encode policy")
}

/// The write policy refuses one matched row. The refusal code claims
/// nothing applied, so no matched row can be rewritten, including the
/// rows the policy admits.
#[test]
fn a_policy_refusal_on_any_matched_row_rewrites_no_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _req, _resp) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let database_id = task.request.database_id.as_u64();
    seed(&mut core, database_id, 1, "alice");
    seed(&mut core, database_id, 2, "bob");
    seed(&mut core, database_id, 3, "alice");

    let updates = vec![(
        "note".to_string(),
        UpdateValue::Literal(
            nodedb_types::json_to_msgpack(&serde_json::json!("new")).expect("encode"),
        ),
    )];
    let policy = nodedb_types::RlsWriteCheck::Predicate(owner_policy("alice"));
    let response = core.execute_bulk_update(
        &task,
        TID,
        BulkUpdateParams {
            collection: COLLECTION,
            filter_bytes: &[],
            updates: &updates,
            returning: None,
            ollp_predicted_surrogates: None,
            ollp_predicted_edges: None,
            rls_filters: &[],
            rls_write_check: &policy,
            resolved_sum_targets: &[],
            declared_primary_key: None,
            valid_time: Default::default(),
        },
    );

    assert_eq!(response.status, Status::Error);
    assert!(
        matches!(
            response.error_code.as_deref(),
            Some(ErrorCode::RejectedAuthz { .. })
        ),
        "got {:?}",
        response.error_code
    );
    for surrogate in [1, 2, 3] {
        assert_eq!(
            note_of(&core, database_id, surrogate),
            serde_json::json!("old"),
            "row {surrogate} must be unchanged"
        );
    }
}
